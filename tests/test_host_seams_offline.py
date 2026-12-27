"""Offline host-seam unit tests for watchdog.py (stdlib Python, synthetic fixtures only).

Covers watchdog.py host seams:
- H1 outcome mapping (`failed` only when `proven_non_send=True`; else `unknown`, never retried)
- Coordinator-minted H1 `send_nonce`, accepted nonce + receipt validation -> `malformed_receipt`
- `live_receipt` propagation (stale & H1) and `live_receipt_claimed`
- Scoped `resolve_principal_for` in `OfflineH1Runtime` and `_require_bound_context`
- `OfflineScanRuntime(h1_runtime_provider=...)` read once per scan and fail-closed on errors
- Public pure `evaluate_card_with_activity`
- Non-blocking idempotent `shutdown`, deferred `finally` lease-checked quiesce, and `register_unload=False`
- Host-supplied per-instance `scanner_id` acceptance and shard fencing

Does not freeze stale-path `missing_auth_or_config` classification for `inject_message False`
or `"Unknown tool: a2a_call"`.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import tempfile
import threading
import unittest
import uuid

import card_predicate as cp
import episode_ledger as el
import handoff
import watchdog


BASE_TS = 1_700_300_000
SCAN_CADENCE = 600

BOARD_MAIN = "personal"
TENANT_MAIN = "personal"
TASK_1 = "t_4a1b2c01"
TASK_2 = "t_4a1b2c02"
OWNER_A = "rory"
OWNER_B = "sandra"
RECIPIENT_R = "rebecca"


def _temp_base_dir() -> str:
    base = os.environ.get("TMPDIR") or os.environ.get("HOME")
    if not base or not os.path.isdir(base):
        raise RuntimeError(f"Expected valid TMPDIR/HOME directory, got {base!r}")
    return base


class _SyntheticContext:
    def __init__(self) -> None:
        self.tools: dict[str, dict[str, object]] = {}
        self.unload_callbacks: list[object] = []

    def register_tool(self, **kwargs: object) -> None:
        name = str(kwargs["name"])
        if name in self.tools:
            raise AssertionError(f"Duplicate tool registration for {name!r}")
        self.tools[name] = dict(kwargs)

    def on_unload(self, callback: object) -> None:
        self.unload_callbacks.append(callback)

    def call(self, tool_name: str, args: object) -> dict[str, object]:
        handler = self.tools[tool_name]["handler"]
        assert callable(handler)
        raw = handler(args)
        assert isinstance(raw, str)
        parsed = json.loads(raw)
        assert isinstance(parsed, dict)
        return parsed


def _make_task(
    *,
    task_id: str = TASK_1,
    status: str = "running",
    assignee: str = OWNER_A,
    tenant: str | None = TENANT_MAIN,
    current_run_id: int = 242,
) -> cp.TaskRow:
    return cp.TaskRow(
        id=task_id,
        status=status,
        assignee=assignee,
        tenant=tenant,
        current_run_id=current_run_id,
        claim_lock=f"manual:{assignee}",
        worker_pid=None,
        scheduled_until=None,
        goal_mode=False,
        workflow_template_id=None,
        claim_expires_at=None,
        source=None,
    )


def _make_run(
    *,
    run_id: int = 242,
    task_id: str = TASK_1,
    profile: str = OWNER_A,
    started_at: int = BASE_TS,
) -> cp.RunRow:
    return cp.RunRow(
        id=run_id,
        task_id=task_id,
        status="running",
        profile=profile,
        claim_lock=f"manual:{profile}",
        started_at=started_at,
        ended_at=None,
        outcome=None,
        worker_pid=None,
        started_at_ns=None,
        source=None,
    )


def _make_snapshot(
    *,
    board_identity: str = BOARD_MAIN,
    tenant: str | None = TENANT_MAIN,
    task: cp.TaskRow | None = None,
    runs: tuple[cp.RunRow, ...] | None = None,
    comments: tuple[cp.CommentRow, ...] = (),
) -> cp.CardSnapshot:
    task_row = _make_task(tenant=tenant) if task is None else task
    run_rows = (_make_run(task_id=task_row.id, run_id=task_row.current_run_id or 242, profile=task_row.assignee or OWNER_A),) if runs is None else tuple(runs)
    return cp.CardSnapshot(
        board_identity=board_identity,
        tenant=tenant,
        task=task_row,
        runs=run_rows,
        comments=tuple(comments),
        unsatisfied_parents=(),
        board_archived=False,
    )


def _make_waiting_snapshot(
    *,
    task_id: str = TASK_1,
    run_id: int = 242,
    assignee: str = OWNER_A,
) -> cp.CardSnapshot:
    return _make_snapshot(
        task=_make_task(task_id=task_id, assignee=assignee, current_run_id=run_id),
        runs=(_make_run(run_id=run_id, task_id=task_id, profile=assignee),),
        comments=(
            cp.CommentRow(
                id=1,
                task_id=task_id,
                author=assignee,
                body=f"[manual-wait run={run_id} approval] awaiting handoff ack",
                created_at=BASE_TS + 1,
                created_at_ns=None,
            ),
        ),
    )


class HostSeamsOfflineTests(unittest.TestCase):
    """Offline tests for host-adapter seams in watchdog.py."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(dir=_temp_base_dir(), prefix="hostseams_")
        self._connections: list[sqlite3.Connection] = []
        self._stores: list[handoff.SQLiteHandoffStore] = []
        self.addCleanup(self._tmp.cleanup)
        self.addCleanup(self._close_resources)

    def _close_resources(self) -> None:
        while self._stores:
            store = self._stores.pop()
            try:
                store.close()
            except Exception:
                pass
        while self._connections:
            conn = self._connections.pop()
            try:
                conn.close()
            except Exception:
                pass

    def _path(self, filename: str) -> str:
        return os.path.join(self._tmp.name, filename)

    def _open_ledger(
        self,
        filename: str,
        *,
        initialize: bool = True,
        scanner_lease_seconds: float = 300,
    ) -> tuple[sqlite3.Connection, el.EpisodeLedger]:
        conn = sqlite3.connect(
            self._path(filename),
            timeout=5.0,
            isolation_level="",
            check_same_thread=False,
        )
        conn.execute("PRAGMA journal_mode=DELETE")
        self._connections.append(conn)
        ledger = el.EpisodeLedger(
            conn,
            scan_interval_seconds=SCAN_CADENCE,
            pre_send_lease_seconds=60,
            scanner_lease_seconds=scanner_lease_seconds,
            initialize=initialize,
        )
        return conn, ledger

    def _open_handoff_store(self, filename: str) -> handoff.SQLiteHandoffStore:
        store = handoff.SQLiteHandoffStore(self._path(filename))
        self._stores.append(store)
        return store

    def _owner_grants(self) -> frozenset[str]:
        return frozenset(
            {
                handoff.GRANT_HANDOFF_SEND,
                handoff.GRANT_REMINDER_SCAN,
                handoff.GRANT_PROGRESS_WRITE,
                handoff.GRANT_HEARTBEAT_WRITE,
            }
        )

    def _make_principal(
        self,
        principal_id: str,
        *,
        board_id: str = BOARD_MAIN,
        tenant_id: str = TENANT_MAIN,
        task_id: str = TASK_1,
        manual_run_id: int = 242,
        grants: frozenset[str],
    ) -> handoff.PrincipalContext:
        return handoff.PrincipalContext(
            principal_id=principal_id,
            scope=handoff.Scope(
                board_id=board_id,
                tenant_id=tenant_id,
                task_id=task_id,
                manual_run_id=manual_run_id,
            ),
            grants=grants,
        )

    def _route_resolver(self, routes: dict[str, tuple[str, str]]):
        def _resolve(
            assignee_id: str,
            board_identity: str,
            tenant: str | None,
            task_id: str,
            run_id: int,
        ) -> watchdog.VerifiedAssigneeRoute | None:
            del board_identity, tenant, task_id, run_id
            spec = routes.get(assignee_id)
            if spec is None:
                return None
            return watchdog.VerifiedAssigneeRoute(
                assignee_id=assignee_id,
                route_id=spec[0],
                channel=spec[1],
                authority_verified=True,
            )

        return _resolve

    def _seed_pending_handoff(
        self,
        name: str,
        *,
        clock: handoff.SyntheticClock,
    ) -> tuple[
        handoff.SQLiteHandoffStore,
        handoff.OfflineHandoffService,
        handoff.PrincipalContext,
        str,
    ]:
        store = self._open_handoff_store(f"{name}_h1.sqlite3")
        store.seed_task(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_MAIN,
            task_id=TASK_1,
            current_manual_run_id=242,
            owner_id=OWNER_A,
            status="running",
            claim_token=f"manual:{OWNER_A}",
            eligible_recipients=(RECIPIENT_R,),
        )
        svc = handoff.OfflineHandoffService(store, clock)
        owner_ctx = self._make_principal(OWNER_A, grants=self._owner_grants())
        created = svc.create_handoff(
            owner_ctx,
            handoff.HandoffPayload(
                request_id=f"req-{name}",
                recipient_id=RECIPIENT_R,
                report_kind="decision",
                summary="Need decision ACK",
                completed="Prepared host seam",
                remaining="Await ACK",
                next_action="ACK handoff",
            ),
        )
        assert created.notification.attempt_id is not None
        svc.record_attempt_result(
            owner_ctx,
            handoff_id=created.handoff_id,
            attempt_id=created.notification.attempt_id,
            outcome="delivered_unacked",
            detail="initial_delivered",
        )
        return store, svc, owner_ctx, created.handoff_id

    def test_h1_unproven_auth_is_unknown_not_retried(self) -> None:
        """Unproven missing_auth_or_config/route_unavailable/transient map to unknown and are never retried; proven_non_send=True maps to failed."""
        approved = (cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),)
        waiting_snap = _make_waiting_snapshot()

        # Unproven non-send for all three statuses must map to unknown and never be retried.
        for status, reason in (
            ("missing_auth_or_config", "http_401_unproven"),
            ("route_unavailable", "route_unproven"),
            ("transient_non_send", "http_429_unproven"),
        ):
            with self.subTest(unproven_status=status):
                clock = handoff.SyntheticClock(BASE_TS)
                store, svc, owner_ctx, hid = self._seed_pending_handoff(
                    f"h1_unproven_{status}", clock=clock
                )
                h1_rt = watchdog.OfflineH1Runtime(
                    service=svc,
                    principal_resolver=lambda c=owner_ctx: c,
                )
                deliveries: list[watchdog.DeliveryRequest] = []

                def _sink(
                    req: watchdog.DeliveryRequest,
                    *,
                    st: str = status,
                    rsn: str = reason,
                    log: list[watchdog.DeliveryRequest] = deliveries,
                ) -> watchdog.DeliveryOutcome:
                    log.append(req)
                    return watchdog.DeliveryOutcome(
                        status=st,
                        proven_non_send=False,
                        reason=rsn,
                        live_receipt=False,
                    )

                _, ledger = self._open_ledger(f"h1_unproven_{status}_ledger.sqlite3")
                scan_rt = watchdog.OfflineScanRuntime(
                    ledger=ledger,
                    shard_id=BOARD_MAIN,
                    scanner_id=f"scanner-h1-unp-{status}",
                    approved_scopes=approved,
                    clock=clock.now,
                    snapshot_provider=lambda: (waiting_snap,),
                    snapshot_revalidator=lambda b, t, tid: waiting_snap,
                    route_resolver=self._route_resolver({RECIPIENT_R: ("route-r", "syn-h1")}),
                    delivery_sink=_sink,
                    dispatcher_guard=lambda: (True, "ok"),
                )
                coord = watchdog.H1Coordinator(offline_runtime=h1_rt, scan_runtime=scan_rt)

                # First reminder scan at +1200s delivers once and records unknown.
                clock.advance(1200)
                res1 = coord.scan_once(respect_cadence=False)
                self.assertIs(res1["ok"], True, res1)
                self.assertEqual(len(deliveries), 1)
                dec1 = res1["decisions"][hid]
                self.assertEqual(dec1["attempt_outcome"], "unknown")
                self.assertEqual(dec1["delivery_status"], "unknown")
                self.assertIs(dec1["delivered"], False)
                self.assertIs(dec1["transient"], False)
                self.assertIs(dec1["live_receipt"], False)
                attempts_after_1 = store.list_attempts(hid)
                self.assertEqual(attempts_after_1[-1].status, "unknown")

                # Subsequent due scan at +2400s must NOT retry delivery after unknown.
                clock.advance(1200)
                res2 = coord.scan_once(respect_cadence=False)
                self.assertIs(res2["ok"], True, res2)
                self.assertEqual(
                    len(deliveries),
                    1,
                    f"Unproven {status} recorded as unknown must never be retried",
                )
                dec2 = res2["decisions"][hid]
                self.assertIs(dec2["delivered"], False)
                self.assertEqual(dec2["attempt_outcome"], "unknown")

        # Proven non-send for all three statuses maps to failed and remains retry-eligible.
        for status, reason in (
            ("missing_auth_or_config", "pre_send_config_refused"),
            ("route_unavailable", "pre_send_route_refused"),
            ("transient_non_send", "pre_send_conn_refused"),
        ):
            with self.subTest(proven_status=status):
                clock = handoff.SyntheticClock(BASE_TS)
                store, svc, owner_ctx, hid = self._seed_pending_handoff(
                    f"h1_proven_{status}", clock=clock
                )
                h1_rt = watchdog.OfflineH1Runtime(
                    service=svc,
                    principal_resolver=lambda c=owner_ctx: c,
                )
                deliveries_p: list[watchdog.DeliveryRequest] = []

                def _proven_sink(
                    req: watchdog.DeliveryRequest,
                    *,
                    st: str = status,
                    rsn: str = reason,
                    log: list[watchdog.DeliveryRequest] = deliveries_p,
                ) -> watchdog.DeliveryOutcome:
                    log.append(req)
                    if len(log) == 1:
                        return watchdog.DeliveryOutcome(
                            status=st,
                            proven_non_send=True,
                            reason=rsn,
                            live_receipt=False,
                        )
                    return watchdog.DeliveryOutcome(
                        status="accepted",
                        receipt_id="rcpt-retry-ok",
                        send_nonce=req.send_nonce,
                        live_receipt=False,
                    )

                _, ledger = self._open_ledger(f"h1_proven_{status}_ledger.sqlite3")
                scan_rt = watchdog.OfflineScanRuntime(
                    ledger=ledger,
                    shard_id=BOARD_MAIN,
                    scanner_id=f"scanner-h1-prv-{status}",
                    approved_scopes=approved,
                    clock=clock.now,
                    snapshot_provider=lambda: (waiting_snap,),
                    snapshot_revalidator=lambda b, t, tid: waiting_snap,
                    route_resolver=self._route_resolver({RECIPIENT_R: ("route-r", "syn-h1")}),
                    delivery_sink=_proven_sink,
                    dispatcher_guard=lambda: (True, "ok"),
                )
                coord = watchdog.H1Coordinator(offline_runtime=h1_rt, scan_runtime=scan_rt)

                clock.advance(1200)
                res1 = coord.scan_once(respect_cadence=False)
                self.assertEqual(len(deliveries_p), 1)
                dec1 = res1["decisions"][hid]
                self.assertEqual(dec1["attempt_outcome"], "failed")
                self.assertEqual(dec1["delivery_status"], status)
                self.assertIs(dec1["transient"], status == "transient_non_send")
                self.assertEqual(store.list_attempts(hid)[-1].status, "failed")

                # Because attempt #2 was proven non-send (failed), attempt #3 IS retry-eligible.
                clock.advance(1200)
                res2 = coord.scan_once(respect_cadence=False)
                self.assertEqual(len(deliveries_p), 2)
                dec2 = res2["decisions"][hid]
                self.assertEqual(dec2["attempt_outcome"], "delivered_unacked")
                self.assertIs(dec2["delivered"], True)

    def test_h1_coordinator_nonce_and_receipt_validation(self) -> None:
        """Coordinator mints 32-hex send_nonce for H1; accepted requires matching nonce and receipt else unknown/malformed_receipt."""
        approved = (cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),)
        waiting_snap = _make_waiting_snapshot()
        hex32_re = re.compile(r"\A[0-9a-f]{32}\Z")

        # 1. Valid accepted with matching nonce + receipt -> delivered_unacked (never ACK).
        clock_ok = handoff.SyntheticClock(BASE_TS)
        store_ok, svc_ok, owner_ok, hid_ok = self._seed_pending_handoff("h1_nonce_ok", clock=clock_ok)
        h1_rt_ok = watchdog.OfflineH1Runtime(service=svc_ok, principal_resolver=lambda: owner_ok)
        reqs_ok: list[watchdog.DeliveryRequest] = []

        def _ok_sink(req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
            reqs_ok.append(req)
            return watchdog.DeliveryOutcome(
                status="accepted",
                receipt_id=f"rcpt-h1-{len(reqs_ok)}",
                send_nonce=req.send_nonce,
                live_receipt=False,
            )

        _, ledger_ok = self._open_ledger("h1_nonce_ok_ledger.sqlite3")
        scan_rt_ok = watchdog.OfflineScanRuntime(
            ledger=ledger_ok,
            shard_id=BOARD_MAIN,
            scanner_id="scanner-h1-nonce-ok",
            approved_scopes=approved,
            clock=clock_ok.now,
            snapshot_provider=lambda: (waiting_snap,),
            snapshot_revalidator=lambda b, t, tid: waiting_snap,
            route_resolver=self._route_resolver({RECIPIENT_R: ("route-r", "syn-h1")}),
            delivery_sink=_ok_sink,
            dispatcher_guard=lambda: (True, "ok"),
        )
        coord_ok = watchdog.H1Coordinator(offline_runtime=h1_rt_ok, scan_runtime=scan_rt_ok)

        clock_ok.advance(1200)
        res_ok1 = coord_ok.scan_once(respect_cadence=False)
        self.assertEqual(len(reqs_ok), 1)
        nonce1 = reqs_ok[0].send_nonce
        self.assertIsInstance(nonce1, str)
        assert isinstance(nonce1, str)
        self.assertRegex(nonce1, hex32_re)
        dec_ok1 = res_ok1["decisions"][hid_ok]
        self.assertEqual(dec_ok1["attempt_outcome"], "delivered_unacked")
        self.assertEqual(dec_ok1["delivery_status"], "delivered_unacked")
        self.assertIs(dec_ok1["delivered"], True)
        self.assertEqual(dec_ok1["send_nonce"], nonce1)
        self.assertEqual(dec_ok1["receipt_id"], "rcpt-h1-1")
        self.assertIs(dec_ok1["malformed_receipt"], False)
        self.assertFalse(svc_ok.get_handoff(owner_ok, hid_ok).acked)

        # Second reminder mints a distinct fresh 32-hex nonce.
        clock_ok.advance(1200)
        coord_ok.scan_once(respect_cadence=False)
        self.assertEqual(len(reqs_ok), 2)
        nonce2 = reqs_ok[1].send_nonce
        self.assertIsInstance(nonce2, str)
        assert isinstance(nonce2, str)
        self.assertRegex(nonce2, hex32_re)
        self.assertNotEqual(nonce1, nonce2)

        # 2. Bad accepted outcomes -> unknown with malformed_receipt and never retried.
        bad_cases = (
            ("nonce_mismatch", lambda req: watchdog.DeliveryOutcome(status="accepted", receipt_id="rcpt-1", send_nonce="0" * 32, live_receipt=True)),
            ("missing_nonce", lambda req: watchdog.DeliveryOutcome(status="accepted", receipt_id="rcpt-1", send_nonce=None, live_receipt=True)),
            ("missing_receipt", lambda req: watchdog.DeliveryOutcome(status="accepted", receipt_id=None, send_nonce=req.send_nonce, live_receipt=True)),
            ("blank_receipt", lambda req: watchdog.DeliveryOutcome(status="accepted", receipt_id="   ", send_nonce=req.send_nonce, live_receipt=True)),
            ("malformed_flag", lambda req: watchdog.DeliveryOutcome(status="accepted", receipt_id="rcpt-1", send_nonce=req.send_nonce, malformed_receipt=True, live_receipt=True)),
        )
        for label, make_outcome in bad_cases:
            with self.subTest(bad_accepted=label):
                clock = handoff.SyntheticClock(BASE_TS)
                store, svc, owner_ctx, hid = self._seed_pending_handoff(f"h1_nonce_{label}", clock=clock)
                h1_rt = watchdog.OfflineH1Runtime(service=svc, principal_resolver=lambda c=owner_ctx: c)
                reqs: list[watchdog.DeliveryRequest] = []

                def _bad_sink(
                    req: watchdog.DeliveryRequest,
                    *,
                    fn=make_outcome,
                    log: list[watchdog.DeliveryRequest] = reqs,
                ) -> watchdog.DeliveryOutcome:
                    log.append(req)
                    return fn(req)

                _, ledger = self._open_ledger(f"h1_nonce_{label}_ledger.sqlite3")
                scan_rt = watchdog.OfflineScanRuntime(
                    ledger=ledger,
                    shard_id=BOARD_MAIN,
                    scanner_id=f"scanner-h1-nonce-{label}",
                    approved_scopes=approved,
                    clock=clock.now,
                    snapshot_provider=lambda: (waiting_snap,),
                    snapshot_revalidator=lambda b, t, tid: waiting_snap,
                    route_resolver=self._route_resolver({RECIPIENT_R: ("route-r", "syn-h1")}),
                    delivery_sink=_bad_sink,
                    dispatcher_guard=lambda: (True, "ok"),
                )
                coord = watchdog.H1Coordinator(offline_runtime=h1_rt, scan_runtime=scan_rt)

                clock.advance(1200)
                res = coord.scan_once(respect_cadence=False)
                self.assertEqual(len(reqs), 1)
                self.assertRegex(str(reqs[0].send_nonce), hex32_re)
                dec = res["decisions"][hid]
                self.assertEqual(dec["attempt_outcome"], "unknown")
                self.assertEqual(dec["attempt_detail"], "malformed_receipt")
                self.assertEqual(dec["delivery_status"], "unknown")
                self.assertIs(dec["delivered"], False)
                self.assertIs(dec["malformed_receipt"], True)
                self.assertIs(dec["live_receipt"], False)
                self.assertIs(res["live_receipt_claimed"], False)
                self.assertEqual(store.list_attempts(hid)[-1].status, "unknown")
                self.assertEqual(store.list_attempts(hid)[-1].outcome_detail, "malformed_receipt")

                # Must not retry on next due scan.
                clock.advance(1200)
                coord.scan_once(respect_cadence=False)
                self.assertEqual(len(reqs), 1)

    def test_live_receipt_propagation_stale_and_h1(self) -> None:
        """live_receipt propagates only on accepted + matching nonce + receipt, setting live_receipt_claimed accordingly."""
        approved = (cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),)
        stale_snap = _make_snapshot()

        # Stale card cases.
        stale_cases = (
            ("live_accepted_valid", lambda req: watchdog.DeliveryOutcome(status="accepted", receipt_id="live-rcpt-1", send_nonce=req.send_nonce, live_receipt=True), True, "accepted"),
            ("synthetic_accepted", lambda req: watchdog.DeliveryOutcome(status="accepted", receipt_id="syn-rcpt-1", send_nonce=req.send_nonce, live_receipt=False), False, "accepted"),
            ("live_wrong_nonce", lambda req: watchdog.DeliveryOutcome(status="accepted", receipt_id="live-rcpt-2", send_nonce="wrong-nonce", live_receipt=True), False, "unknown"),
            ("live_missing_receipt", lambda req: watchdog.DeliveryOutcome(status="accepted", receipt_id=None, send_nonce=req.send_nonce, live_receipt=True), False, "unknown"),
            ("live_malformed_flag", lambda req: watchdog.DeliveryOutcome(status="accepted", receipt_id="live-rcpt-3", send_nonce=req.send_nonce, malformed_receipt=True, live_receipt=True), False, "unknown"),
            ("live_on_unknown", lambda req: watchdog.DeliveryOutcome(status="unknown", reason="timeout", live_receipt=True), False, "unknown"),
        )
        for label, make_outcome, expect_live, expect_state in stale_cases:
            with self.subTest(stale_case=label):
                clock = handoff.SyntheticClock(BASE_TS + 1200)
                _, ledger = self._open_ledger(f"live_stale_{label}.sqlite3")
                scan_rt = watchdog.OfflineScanRuntime(
                    ledger=ledger,
                    shard_id=BOARD_MAIN,
                    scanner_id=f"scanner-live-{label}",
                    approved_scopes=approved,
                    clock=clock.now,
                    snapshot_provider=lambda: (stale_snap,),
                    snapshot_revalidator=lambda b, t, tid: stale_snap,
                    route_resolver=self._route_resolver({OWNER_A: ("route-a", "a2a")}),
                    delivery_sink=make_outcome,
                    dispatcher_guard=lambda: (True, "ok"),
                )
                res = watchdog.H1Coordinator(scan_runtime=scan_rt).scan_once(respect_cadence=False)
                self.assertIs(res["ok"], True, res)
                self.assertEqual(res["cards"][0]["committed_ledger_state"], expect_state)
                self.assertIs(res["cards"][0]["live_receipt"], expect_live)
                self.assertIs(res["live_receipt_claimed"], expect_live)

        # H1 reminder live_receipt=True accepted + valid nonce + receipt.
        with self.subTest(h1_case="live_accepted_valid"):
            clock = handoff.SyntheticClock(BASE_TS)
            _, svc, owner_ctx, hid = self._seed_pending_handoff("live_h1_ok", clock=clock)
            h1_rt = watchdog.OfflineH1Runtime(service=svc, principal_resolver=lambda: owner_ctx)
            waiting_snap = _make_waiting_snapshot()
            _, ledger = self._open_ledger("live_h1_ok_ledger.sqlite3")
            scan_rt = watchdog.OfflineScanRuntime(
                ledger=ledger,
                shard_id=BOARD_MAIN,
                scanner_id="scanner-live-h1",
                approved_scopes=approved,
                clock=clock.now,
                snapshot_provider=lambda: (waiting_snap,),
                snapshot_revalidator=lambda b, t, tid: waiting_snap,
                route_resolver=self._route_resolver({RECIPIENT_R: ("route-r", "a2a")}),
                delivery_sink=lambda req: watchdog.DeliveryOutcome(
                    status="accepted",
                    receipt_id="live-h1-rcpt-1",
                    send_nonce=req.send_nonce,
                    live_receipt=True,
                ),
                dispatcher_guard=lambda: (True, "ok"),
            )
            clock.advance(1200)
            res = watchdog.H1Coordinator(offline_runtime=h1_rt, scan_runtime=scan_rt).scan_once(
                respect_cadence=False
            )
            self.assertIs(res["ok"], True, res)
            self.assertIs(res["decisions"][hid]["live_receipt"], True)
            self.assertIs(res["admitted"][0]["live_receipt"], True)
            self.assertIs(res["live_receipt_claimed"], True)

    def test_scoped_resolve_principal_for_in_runtime_and_tool_handlers(self) -> None:
        """OfflineH1Runtime.resolve_principal_for(board, task_id, run_id) is used by _require_bound_context across tools."""
        clock = handoff.SyntheticClock(BASE_TS)
        store = self._open_handoff_store("scoped_h1.sqlite3")
        store.seed_task(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_MAIN,
            task_id=TASK_1,
            current_manual_run_id=242,
            owner_id=OWNER_A,
            status="running",
            claim_token=f"manual:{OWNER_A}",
            eligible_recipients=(RECIPIENT_R,),
        )
        store.seed_task(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_MAIN,
            task_id=TASK_2,
            current_manual_run_id=243,
            owner_id=OWNER_B,
            status="running",
            claim_token=f"manual:{OWNER_B}",
            eligible_recipients=(RECIPIENT_R,),
        )
        svc = handoff.OfflineHandoffService(store, clock)
        ctx_t1 = self._make_principal(OWNER_A, task_id=TASK_1, manual_run_id=242, grants=self._owner_grants())
        ctx_t2 = self._make_principal(OWNER_B, task_id=TASK_2, manual_run_id=243, grants=self._owner_grants())
        ctx_ack_t1 = self._make_principal(
            RECIPIENT_R,
            task_id=TASK_1,
            manual_run_id=242,
            grants=frozenset({handoff.GRANT_HANDOFF_ACK}),
        )

        seen_scopes: list[tuple[str, str, int]] = []
        mode = ["owner"]

        def _scoped_resolver(board: str, task_id: str, run_id: int) -> handoff.PrincipalContext | None:
            seen_scopes.append((board, task_id, run_id))
            if board == "no-tenant-board":
                raise handoff.HandoffError("Board requires non-null tenant", code="tenant_required")
            if mode[0] == "mismatch":
                return ctx_t2
            if mode[0] == "ack":
                return ctx_ack_t1 if (board, task_id, run_id) == (BOARD_MAIN, TASK_1, 242) else None
            mapping = {
                (BOARD_MAIN, TASK_1, 242): ctx_t1,
                (BOARD_MAIN, TASK_2, 243): ctx_t2,
            }
            return mapping.get((board, task_id, run_id))

        insp_box: list[handoff.SyntheticInspection | None] = [None]
        h1_rt = watchdog.OfflineH1Runtime(
            service=svc,
            scoped_principal_resolver=_scoped_resolver,
            inspection_resolver=lambda: insp_box[0],
        )
        self.assertIsNone(h1_rt.resolve_principal())
        self.assertEqual(h1_rt.resolve_principal_for(BOARD_MAIN, TASK_1, 242), ctx_t1)
        self.assertEqual(h1_rt.resolve_principal_for(BOARD_MAIN, TASK_2, 243), ctx_t2)

        ctx = _SyntheticContext()
        watchdog.register_h1_tools(ctx, offline_runtime=h1_rt)

        # Progress on TASK_1 and TASK_2 resolved via single scoped runtime.
        p1 = ctx.call(
            "kanban_progress",
            {"board": BOARD_MAIN, "task_id": TASK_1, "run_id": 242, "evidence": "task1 progress"},
        )
        self.assertIs(p1["ok"], True, p1)
        p2 = ctx.call(
            "kanban_progress",
            {"board": BOARD_MAIN, "task_id": TASK_2, "run_id": 243, "evidence": "task2 progress"},
        )
        self.assertIs(p2["ok"], True, p2)

        # Handoff + ACK through scoped resolver.
        h_res = ctx.call(
            "kanban_handoff",
            {
                "board": BOARD_MAIN,
                "task_id": TASK_1,
                "run_id": 242,
                "request_id": "req-scoped-1",
                "recipient": RECIPIENT_R,
                "report": "intermediate",
                "summary": "Scoped handoff",
                "completed": "Done",
                "remaining": "Review",
                "next_action": "ACK",
            },
        )
        self.assertIs(h_res["ok"], True, h_res)
        hid = h_res["persistence"]["handoff_id"]

        mode[0] = "ack"
        ack_res = ctx.call(
            "kanban_ack",
            {"board": BOARD_MAIN, "task_id": TASK_1, "run_id": 242, "handoff_id": hid},
        )
        self.assertIs(ack_res["ok"], True, ack_res)
        self.assertIs(ack_res["ack"]["acked"], True)

        # Heartbeat through scoped resolver.
        mode[0] = "owner"
        insp_box[0] = svc.inspect_task_for_heartbeat(ctx_t1, summary="checked task1")
        hb_res = ctx.call(
            "kanban_manual_heartbeat",
            {"board": BOARD_MAIN, "task_id": TASK_1, "run_id": 242, "note": "alive"},
        )
        self.assertIs(hb_res["ok"], True, hb_res)

        # Unresolved scope -> unqualified_binding; tenant_required error propagates; mismatched scope -> scope_mismatch.
        missing_res = ctx.call(
            "kanban_progress",
            {"board": BOARD_MAIN, "task_id": "t_deadbeef", "run_id": 99, "evidence": "none"},
        )
        self.assertIs(missing_res["ok"], False)
        self.assertEqual(missing_res["code"], "unqualified_binding")

        tenant_res = ctx.call(
            "kanban_progress",
            {"board": "no-tenant-board", "task_id": TASK_1, "run_id": 242, "evidence": "none"},
        )
        self.assertIs(tenant_res["ok"], False)
        self.assertEqual(tenant_res["code"], "tenant_required")

        mode[0] = "mismatch"
        mismatch_res = ctx.call(
            "kanban_progress",
            {"board": BOARD_MAIN, "task_id": TASK_1, "run_id": 242, "evidence": "wrong"},
        )
        self.assertIs(mismatch_res["ok"], False)
        self.assertEqual(mismatch_res["code"], "scope_mismatch")

        self.assertIn((BOARD_MAIN, TASK_1, 242), seen_scopes)
        self.assertIn((BOARD_MAIN, TASK_2, 243), seen_scopes)

    def test_h1_runtime_provider_read_once_per_scan_and_fail_closed(self) -> None:
        """OfflineScanRuntime(h1_runtime_provider=...) is called once per scan and fails closed on errors."""
        clock = handoff.SyntheticClock(BASE_TS)
        store = self._open_handoff_store("provider_h1.sqlite3")
        store.seed_task(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_MAIN,
            task_id=TASK_1,
            current_manual_run_id=242,
            owner_id=OWNER_A,
            status="running",
            claim_token=f"manual:{OWNER_A}",
            eligible_recipients=(RECIPIENT_R,),
        )
        svc = handoff.OfflineHandoffService(store, clock)
        owner_ctx = self._make_principal(OWNER_A, grants=self._owner_grants())

        # Record progress at +500s so card is healthy at +1200s (700s quiet) when runtime is provided.
        clock.advance(500)
        svc.record_progress(owner_ctx, evidence="progress via provider")

        snap = _make_snapshot()
        provider_calls = [0]
        active_runtimes: list[watchdog.OfflineH1Runtime] = [
            watchdog.OfflineH1Runtime(service=svc, principal_resolver=lambda: owner_ctx)
        ]

        def _provider() -> tuple[watchdog.OfflineH1Runtime, ...]:
            provider_calls[0] += 1
            return tuple(active_runtimes)

        deliveries: list[watchdog.DeliveryRequest] = []
        _, ledger = self._open_ledger("provider_ledger.sqlite3")
        scan_rt = watchdog.OfflineScanRuntime(
            ledger=ledger,
            shard_id=BOARD_MAIN,
            scanner_id="scanner-provider",
            approved_scopes=(cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),),
            clock=clock.now,
            snapshot_provider=lambda: (snap,),
            snapshot_revalidator=lambda b, t, tid: snap,
            route_resolver=self._route_resolver({OWNER_A: ("route-a", "syn")}),
            delivery_sink=lambda req: (
                deliveries.append(req),
                watchdog.DeliveryOutcome(status="accepted", receipt_id="rcpt-p", send_nonce=req.send_nonce),
            )[1],
            dispatcher_guard=lambda: (True, "ok"),
            h1_runtime_provider=_provider,
        )
        coord = watchdog.H1Coordinator(scan_runtime=scan_rt)

        # At +1200s (700s after progress): provider read ONCE, progress suppresses stale delivery.
        clock.advance(700)
        res1 = coord.scan_once(respect_cadence=False)
        self.assertIs(res1["ok"], True, res1)
        self.assertEqual(provider_calls[0], 1)
        self.assertEqual(len(deliveries), 0)
        self.assertEqual(res1["cards"][0]["predicate_reason"], "healthy_within_threshold")

        # At +1400s (900s after progress): provider read ONCE more, stale card fires.
        clock.advance(200)
        res2 = coord.scan_once(respect_cadence=False)
        self.assertIs(res2["ok"], True, res2)
        self.assertEqual(provider_calls[0], 2)
        self.assertEqual(len(deliveries), 1)

        # Provider raising or returning malformed entries fails closed with 0 deliveries.
        for label, bad_provider in (
            ("raises", lambda: (_ for _ in ()).throw(RuntimeError("boom"))),
            ("bad_type", lambda: ("not-a-runtime",)),  # type: ignore[return-value]
            ("string", lambda: "invalid"),  # type: ignore[return-value]
        ):
            with self.subTest(bad_provider=label):
                bad_dels: list[watchdog.DeliveryRequest] = []
                _, bad_ledger = self._open_ledger(f"provider_bad_{label}.sqlite3")
                bad_rt = watchdog.OfflineScanRuntime(
                    ledger=bad_ledger,
                    shard_id=BOARD_MAIN,
                    scanner_id=f"scanner-bad-{label}",
                    approved_scopes=(cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),),
                    clock=clock.now,
                    snapshot_provider=lambda: (snap,),
                    snapshot_revalidator=lambda b, t, tid: snap,
                    route_resolver=self._route_resolver({OWNER_A: ("route-a", "syn")}),
                    delivery_sink=lambda req, log=bad_dels: (
                        log.append(req),
                        watchdog.DeliveryOutcome(status="accepted", receipt_id="x", send_nonce=req.send_nonce),
                    )[1],
                    dispatcher_guard=lambda: (True, "ok"),
                    h1_runtime_provider=bad_provider,
                )
                bad_res = watchdog.H1Coordinator(scan_runtime=bad_rt).scan_once(respect_cadence=False)
                self.assertIs(bad_res["ok"], False)
                self.assertIs(bad_res["scanned"], False)
                self.assertEqual(bad_res["code"], "h1_runtime_unavailable")
                self.assertEqual(len(bad_dels), 0)

    def test_public_evaluate_card_with_activity_pure_function(self) -> None:
        """watchdog.evaluate_card_with_activity is a public pure function usable without a coordinator."""
        self.assertTrue(
            callable(getattr(watchdog, "evaluate_card_with_activity", None)),
            "watchdog.evaluate_card_with_activity must be exported as a public callable",
        )
        approved = frozenset({cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN)})
        snap = _make_snapshot()

        # Without H1 runtimes: stale at BASE_TS + 900.
        dec_no_act = watchdog.evaluate_card_with_activity(
            snap,
            now_ts=BASE_TS + 900,
            approved_scopes=approved,
        )
        self.assertIs(dec_no_act.eligible, True)
        self.assertEqual(dec_no_act.reason, "eligible_stale")

        # With novel registered progress at +500s: healthy at +1200s, stale with combined progress_seq at +1400s.
        clock = handoff.SyntheticClock(BASE_TS + 500)
        store = self._open_handoff_store("pub_eval_h1.sqlite3")
        store.seed_task(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_MAIN,
            task_id=TASK_1,
            current_manual_run_id=242,
            owner_id=OWNER_A,
            status="running",
            claim_token=f"manual:{OWNER_A}",
            eligible_recipients=(RECIPIENT_R,),
        )
        svc = handoff.OfflineHandoffService(store, clock)
        owner_ctx = self._make_principal(OWNER_A, grants=self._owner_grants())
        svc.record_progress(owner_ctx, evidence="public eval progress")
        rt1 = watchdog.OfflineH1Runtime(service=svc, principal_resolver=lambda: owner_ctx)
        rt2 = watchdog.OfflineH1Runtime(service=svc, principal_resolver=lambda: owner_ctx)

        dec_healthy = watchdog.evaluate_card_with_activity(
            snap,
            now_ts=BASE_TS + 1200,
            approved_scopes=approved,
            h1_runtimes=(rt1, rt2),
        )
        self.assertIs(dec_healthy.eligible, False)
        self.assertEqual(dec_healthy.reason, "healthy_within_threshold")

        dec_stale = watchdog.evaluate_card_with_activity(
            snap,
            now_ts=BASE_TS + 1400,
            approved_scopes=approved,
            h1_runtimes=(rt1, rt2),
        )
        self.assertIs(dec_stale.eligible, True)
        self.assertEqual(dec_stale.reason, "eligible_stale")
        self.assertIsNotNone(dec_stale.episode)
        assert dec_stale.episode is not None
        self.assertEqual(dec_stale.episode.last_novel_progress_comment_id, 1 << 32)

        # Disagreeing second store fails closed with ambiguous_activity_state.
        store_other = self._open_handoff_store("pub_eval_h1_other.sqlite3")
        store_other.seed_task(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_MAIN,
            task_id=TASK_1,
            current_manual_run_id=242,
            owner_id=OWNER_A,
            status="running",
            claim_token=f"manual:{OWNER_A}",
            eligible_recipients=(RECIPIENT_R,),
        )
        svc_other = handoff.OfflineHandoffService(store_other, clock)
        rt_other = watchdog.OfflineH1Runtime(service=svc_other, principal_resolver=lambda: owner_ctx)
        dec_ambig = watchdog.evaluate_card_with_activity(
            snap,
            now_ts=BASE_TS + 1400,
            approved_scopes=approved,
            h1_runtimes=(rt1, rt_other),
        )
        self.assertIs(dec_ambig.eligible, False)
        self.assertEqual(dec_ambig.reason, "ambiguous_activity_state")

    def test_non_blocking_idempotent_shutdown_finally_quiesce_and_register_unload(self) -> None:
        """Shutdown is non-blocking and idempotent, scan_once finally quiesces lease-checked, register_unload=False skips on_unload."""
        # 1. register_h1_tools(register_unload=False) skips ctx.on_unload; default registers once.
        ctx_host = _SyntheticContext()
        watchdog.register_h1_tools(ctx_host, register_unload=False)
        self.assertEqual(ctx_host.unload_callbacks, [])
        self.assertIn("kanban_handoff", ctx_host.tools)

        ctx_off = _SyntheticContext()
        coord_off = watchdog.register_h1_tools(ctx_off)
        self.assertEqual(ctx_off.unload_callbacks, [coord_off.shutdown])

        # 2. Non-blocking shutdown during blocked delivery + deferred finally quiesce + idempotent repeat.
        clock = handoff.SyntheticClock(BASE_TS + 1200)
        snap = _make_snapshot()
        approved = (cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),)
        in_delivery = threading.Event()
        release_delivery = threading.Event()

        def _blocking_sink(req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
            in_delivery.set()
            release_delivery.wait(timeout=5.0)
            return watchdog.DeliveryOutcome(
                status="accepted",
                receipt_id="rcpt-after-unblock",
                send_nonce=req.send_nonce,
                live_receipt=False,
            )

        _, ledger1 = self._open_ledger("shutdown_drain.sqlite3")
        scan_rt1 = watchdog.OfflineScanRuntime(
            ledger=ledger1,
            shard_id=BOARD_MAIN,
            scanner_id=f"default:{uuid.uuid4().hex}",
            approved_scopes=approved,
            clock=clock.now,
            snapshot_provider=lambda: (snap,),
            snapshot_revalidator=lambda b, t, tid: snap,
            route_resolver=self._route_resolver({OWNER_A: ("route-a", "syn")}),
            delivery_sink=_blocking_sink,
            dispatcher_guard=lambda: (True, "ok"),
        )
        coord1 = watchdog.H1Coordinator(scan_runtime=scan_rt1)

        scan_result_box: list[dict[str, object]] = []
        worker = threading.Thread(
            target=lambda: scan_result_box.append(coord1.scan_once(respect_cadence=False))
        )
        worker.start()
        self.assertTrue(in_delivery.wait(timeout=5.0), "scan_once did not reach delivery sink")

        # Shutdown while scan holds _scan_lock must return immediately with deferred=True.
        shut1 = coord1.shutdown(blocking=False)
        self.assertIs(shut1["ok"], True, shut1)
        self.assertIs(shut1["deferred"], True, shut1)
        self.assertIs(shut1["stopped"], True, shut1)
        self.assertTrue(coord1.is_stopped)

        # Second call while still in flight is also non-blocking and deferred.
        shut2 = coord1.shutdown()
        self.assertIs(shut2["ok"], True, shut2)
        self.assertIs(shut2["deferred"], True, shut2)

        # Unblock delivery -> scan_once finally quiesces + reconciles lease cleanly.
        release_delivery.set()
        worker.join(timeout=5.0)
        self.assertFalse(worker.is_alive())
        self.assertEqual(len(scan_result_box), 1)

        # Post-drain shutdown is idempotent and does not touch the ledger again.
        shut3 = coord1.shutdown()
        self.assertIs(shut3["ok"], True, shut3)
        self.assertIs(shut3["stopped"], True, shut3)
        self.assertIs(shut3["deferred"], False, shut3)
        self.assertIs(shut3["quiesced"], False, shut3)

        # Fresh coordinator on the same shard immediately acquires (no shard_busy / reconcile needed).
        _, ledger2 = self._open_ledger("shutdown_drain.sqlite3", initialize=False)
        acq = ledger2.acquire_scanner(BOARD_MAIN, f"default:{uuid.uuid4().hex}", now_ts=clock.now())
        self.assertTrue(acq.acquired, f"Expected clean acquisition after deferred finally quiesce, got {acq}")

        # 3. Reload fencing: if lease expired and a new instance took over before old finally runs,
        #    old finally's lease-checked quiesce returns False and does NOT disturb the new instance.
        clock_r = handoff.SyntheticClock(BASE_TS + 1200)
        in_del_r = threading.Event()
        rel_del_r = threading.Event()
        _, ldg_old = self._open_ledger("reload_fence.sqlite3", scanner_lease_seconds=60)
        rt_old = watchdog.OfflineScanRuntime(
            ledger=ldg_old,
            shard_id=BOARD_MAIN,
            scanner_id=f"default:{uuid.uuid4().hex}",
            approved_scopes=approved,
            clock=clock_r.now,
            snapshot_provider=lambda: (snap,),
            snapshot_revalidator=lambda b, t, tid: snap,
            route_resolver=self._route_resolver({OWNER_A: ("route-a", "syn")}),
            delivery_sink=lambda req: (
                in_del_r.set(),
                rel_del_r.wait(timeout=5.0),
                watchdog.DeliveryOutcome(status="accepted", receipt_id="late", send_nonce=req.send_nonce),
            )[2],
            dispatcher_guard=lambda: (True, "ok"),
        )
        coord_old = watchdog.H1Coordinator(scan_runtime=rt_old)
        old_box: list[dict[str, object]] = []
        t_old = threading.Thread(target=lambda: old_box.append(coord_old.scan_once(respect_cadence=False)))
        t_old.start()
        self.assertTrue(in_del_r.wait(timeout=5.0))

        # Request shutdown on old instance (deferred).
        self.assertIs(coord_old.shutdown(blocking=False)["deferred"], True)

        # Advance past old lease expiry; new instance reconciles and acquires generation+1.
        clock_r.advance(120)
        _, ldg_new = self._open_ledger("reload_fence.sqlite3", initialize=False, scanner_lease_seconds=60)
        rec_new = ldg_new.reconcile_shard(BOARD_MAIN, now_ts=clock_r.now())
        self.assertTrue(rec_new.quiesced)
        acq_new = ldg_new.acquire_scanner(BOARD_MAIN, f"default:{uuid.uuid4().hex}", now_ts=clock_r.now())
        self.assertTrue(acq_new.acquired)
        assert acq_new.lease is not None

        # Unblock old instance: its finally must NOT quiesce or reconcile the new instance's active lease.
        rel_del_r.set()
        t_old.join(timeout=5.0)
        self.assertFalse(t_old.is_alive())

        # Verify new instance's lease is still active and renewable.
        renewed = ldg_new.renew_scanner(acq_new.lease, now_ts=clock_r.now() + 10)
        self.assertTrue(renewed.acquired, f"New instance lease was disrupted by old finally: {renewed}")

    def test_host_supplied_per_instance_scanner_id(self) -> None:
        """Host-supplied per-instance scanner_id (<profile>:<uuid4>) is accepted and fences reloads."""
        clock = handoff.SyntheticClock(BASE_TS + 1200)
        snap = _make_snapshot()
        approved = (cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),)
        sid1 = f"default:{uuid.uuid4().hex}"
        sid2 = f"default:{uuid.uuid4().hex}"
        self.assertNotEqual(sid1, sid2)

        _, ldg1 = self._open_ledger("per_inst_sid.sqlite3")
        rt1 = watchdog.OfflineScanRuntime(
            ledger=ldg1,
            shard_id="kmw:personal",
            scanner_id=sid1,
            approved_scopes=approved,
            clock=clock.now,
            snapshot_provider=lambda: (snap,),
            snapshot_revalidator=lambda b, t, tid: snap,
            route_resolver=self._route_resolver({OWNER_A: ("route-a", "syn")}),
            delivery_sink=lambda req: watchdog.DeliveryOutcome(
                status="accepted", receipt_id="rcpt-sid-1", send_nonce=req.send_nonce
            ),
            dispatcher_guard=lambda: (True, "ok"),
        )
        coord1 = watchdog.H1Coordinator(scan_runtime=rt1)
        res1 = coord1.scan_once(respect_cadence=False)
        self.assertIs(res1["ok"], True, res1)
        self.assertEqual(res1["scanner_id"], sid1)
        self.assertEqual(res1["shard_id"], "kmw:personal")

        # Second instance on the same shard is fenced while first lease is live.
        _, ldg2 = self._open_ledger("per_inst_sid.sqlite3", initialize=False)
        rt2 = watchdog.OfflineScanRuntime(
            ledger=ldg2,
            shard_id="kmw:personal",
            scanner_id=sid2,
            approved_scopes=approved,
            clock=clock.now,
            snapshot_provider=lambda: (snap,),
            snapshot_revalidator=lambda b, t, tid: snap,
            route_resolver=self._route_resolver({OWNER_A: ("route-a", "syn")}),
            delivery_sink=lambda req: watchdog.DeliveryOutcome(
                status="accepted", receipt_id="rcpt-sid-2", send_nonce=req.send_nonce
            ),
            dispatcher_guard=lambda: (True, "ok"),
        )
        coord2 = watchdog.H1Coordinator(scan_runtime=rt2)
        res2 = coord2.scan_once(respect_cadence=False)
        self.assertIs(res2["ok"], True, res2)
        self.assertIs(res2["scanned"], False)
        self.assertEqual(res2["skipped_reason"], "shard_busy")

        # After coord1 shuts down cleanly, coord2 acquires generation+1 with its own scanner_id.
        shut = coord1.shutdown(now_ts=clock.now())
        self.assertIs(shut["ok"], True)
        res3 = coord2.scan_once(respect_cadence=False)
        self.assertIs(res3["ok"], True, res3)
        self.assertIs(res3["scanned"], True)
        self.assertEqual(res3["scanner_id"], sid2)
        self.assertGreater(res3["scanner_generation"], res1["scanner_generation"])


if __name__ == "__main__":
    unittest.main()
