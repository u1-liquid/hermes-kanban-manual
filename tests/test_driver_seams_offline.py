"""Offline plugin-seam detectors for watchdog.py and handoff.py.

Covers (stdlib Python only, synthetic profiles/clock, isolated TMPDIR):
- watchdog.py lease renewal & lease_lost:
  * test_scan_renews_lease_below_threshold_before_reserve:
    boundaries 269, 270, and 271 seconds remaining; renewed lease propagation to
    subsequent reserve and coordinator._active_lease; scan now_ts preserved for
    predicate/reserve/commit.
  * test_scan_stops_on_lease_lost_and_defers_remaining_cards:
    renew lease_expired, renew stale_generation, and reserve-fence variants
    (scanner_not_active, stale_generation); zero reserves after loss; H1 skipped;
    processed card reports and deferred task ids reported; LedgerError on renew
    takes ledger_error path; non-fence non-reserved status unchanged.
- handoff.py read-only list helpers:
  * test_list_task_states_is_read_only:
    total_changes unchanged, ordered by (tenant_id, task_id), other boards excluded.
  * test_list_pending_sent_handoffs_is_grant_checked_read_only:
    ACK-only recipient refused, persona/stale-run/non-owner refused, send and
    reminder_scan grants allowed, acked and stale-run handoffs excluded,
    ordered by handoff_id, zero rows written (no sender_scan_state, no attempt).
"""

from __future__ import annotations

import os
from pathlib import Path
import sqlite3
import tempfile
import unittest

import card_predicate as cp
import episode_ledger as el
import handoff
import watchdog


BASE_TS = 1_700_500_000

BOARD_MAIN = "board-syn-main"
BOARD_OTHER = "board-syn-other"
TENANT_A = "tenant-syn-a"
TENANT_B = "tenant-syn-b"
TASK_1 = "t_11111111"
TASK_2 = "t_22222222"
TASK_3 = "t_33333333"

OWNER_A = "syn-owner-a"
OWNER_B = "syn-owner-b"
RECIP_A = "syn-recip-a"
RECIP_B = "syn-recip-b"
PERSONA_1 = "persona-syn-1"


def _temp_base_dir() -> str:
    base = os.environ.get("TMPDIR") or os.environ.get("HOME")
    if not base or not os.path.isdir(base):
        raise RuntimeError(f"Expected valid TMPDIR/HOME directory, got {base!r}")
    return base


def _make_snapshot(
    *,
    board: str = BOARD_MAIN,
    tenant: str = TENANT_A,
    task_id: str = TASK_1,
    run_id: int = 1,
    assignee: str = OWNER_A,
    started_at: int = BASE_TS,
) -> cp.CardSnapshot:
    task = cp.TaskRow(
        id=task_id,
        status="running",
        assignee=assignee,
        tenant=tenant,
        current_run_id=run_id,
        claim_lock=f"manual:{assignee}",
        worker_pid=None,
        scheduled_until=None,
        goal_mode=False,
        workflow_template_id=None,
        claim_expires_at=None,
        source=None,
    )
    run = cp.RunRow(
        id=run_id,
        task_id=task_id,
        status="running",
        profile=assignee,
        claim_lock=f"manual:{assignee}",
        started_at=started_at,
        ended_at=None,
        outcome=None,
        worker_pid=None,
        started_at_ns=None,
        source=None,
    )
    return cp.CardSnapshot(
        board_identity=board,
        tenant=tenant,
        task=task,
        runs=(run,),
        comments=(),
        unsatisfied_parents=(),
        board_archived=False,
    )


class _SpyEpisodeLedger(el.EpisodeLedger):
    """Thin EpisodeLedger subclass recording renew_scanner and reserve calls."""

    def __init__(self, conn: sqlite3.Connection, **kwargs) -> None:
        super().__init__(conn, **kwargs)
        self.renew_calls: list[tuple[el.ScannerLease, float, el.ScannerAcquireResult]] = []
        self.reserve_calls: list[tuple[el.ScannerLease, str, float, el.ReserveResult]] = []
        self.raise_on_renew: Exception | None = None
        self.after_record_send_accepted: list[object] = []

    def record_send_accepted(
        self,
        ticket: el.SendTicket,
        receipt: el.SendReceipt | None,
        *,
        now_ts: int | float,
    ) -> el.OutcomeResult:
        res = super().record_send_accepted(ticket, receipt, now_ts=now_ts)
        while self.after_record_send_accepted:
            cb = self.after_record_send_accepted.pop(0)
            assert callable(cb)
            cb()
        return res

    def renew_scanner(
        self,
        lease: el.ScannerLease,
        *,
        now_ts: int | float,
        lease_duration_seconds: float | None = None,
    ) -> el.ScannerAcquireResult:
        if self.raise_on_renew is not None:
            raise self.raise_on_renew
        res = super().renew_scanner(
            lease,
            now_ts=now_ts,
            lease_duration_seconds=lease_duration_seconds,
        )
        self.renew_calls.append((lease, float(now_ts), res))
        return res

    def reserve(
        self,
        lease: el.ScannerLease,
        decision: cp.CardDecision,
        *,
        now_ts: int | float,
        pre_send_lease_seconds: float | None = None,
    ) -> el.ReserveResult:
        res = super().reserve(
            lease,
            decision,
            now_ts=now_ts,
            pre_send_lease_seconds=pre_send_lease_seconds,
        )
        tid = decision.episode.task_id if decision.episode is not None else ""
        self.reserve_calls.append((lease, tid, float(now_ts), res))
        return res


class _SpyHandoffService(handoff.OfflineHandoffService):
    """Tracks scan_reminders invocations to verify H1 step is skipped on lease_lost."""

    def __init__(
        self,
        store: handoff.SQLiteHandoffStore,
        clock: handoff.SyntheticClock,
        *,
        reminder_recipient: str | None = None,
    ) -> None:
        super().__init__(store, clock, reminder_recipient=reminder_recipient)
        self.scan_reminders_calls = 0

    def scan_reminders(self, ctx: handoff.PrincipalContext) -> handoff.ScanResult:
        self.scan_reminders_calls += 1
        return super().scan_reminders(ctx)


class DriverSeamsOfflineTests(unittest.TestCase):
    """Offline detectors for driver plugin seams in watchdog.py and handoff.py."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(dir=_temp_base_dir(), prefix="driver_seams_")
        self.addCleanup(self._tmp.cleanup)
        self._dir = Path(self._tmp.name)

    def _open_ledger(
        self,
        name: str,
        *,
        initialize: bool = True,
        scanner_lease_seconds: float = 300.0,
    ) -> tuple[sqlite3.Connection, _SpyEpisodeLedger]:
        conn = sqlite3.connect(str(self._dir / name))
        self.addCleanup(conn.close)
        ldg = _SpyEpisodeLedger(
            conn,
            initialize=initialize,
            scanner_lease_seconds=scanner_lease_seconds,
        )
        return conn, ldg

    def _open_handoff_store(self, name: str) -> handoff.SQLiteHandoffStore:
        store = handoff.SQLiteHandoffStore(str(self._dir / name))
        self.addCleanup(store.close)
        return store

    @staticmethod
    def _route_resolver(
        expected_assignee: str,
        board_identity: str,
        tenant: str | None,
        task_id: str,
        run_id: int,
    ) -> watchdog.VerifiedAssigneeRoute:
        return watchdog.VerifiedAssigneeRoute(
            assignee_id=expected_assignee,
            route_id=f"route:{expected_assignee}",
            channel="syn",
            authority_verified=True,
        )

    def test_scan_renews_lease_below_threshold_before_reserve(self) -> None:
        """Test boundaries 269, 270, 271s remaining and renewed lease propagation."""
        approved = (cp.ApprovedBoardScope(BOARD_MAIN, TENANT_A),)
        snap1 = _make_snapshot(task_id=TASK_1, started_at=BASE_TS)
        snap2 = _make_snapshot(task_id=TASK_2, started_at=BASE_TS)
        snaps = {TASK_1: snap1, TASK_2: snap2}

        for remaining_secs, expect_renew in ((271, False), (270, False), (269, True)):
            with self.subTest(remaining_secs=remaining_secs):
                clock = handoff.SyntheticClock(BASE_TS + 1200)
                scan_start = float(clock.now())
                elapsed = 300 - remaining_secs  # lease_seconds=300 -> remaining = 300 - elapsed
                conn, ledger = self._open_ledger(
                    f"d2_boundary_{remaining_secs}.sqlite3",
                    scanner_lease_seconds=300.0,
                )

                def _deliver(req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
                    if req.task_id == TASK_1:
                        clock.advance(elapsed)
                    return watchdog.DeliveryOutcome(
                        status="accepted",
                        receipt_id=f"rcpt-{req.task_id}",
                        send_nonce=req.send_nonce,
                    )

                rt = watchdog.OfflineScanRuntime(
                    ledger=ledger,
                    shard_id=f"kmw:{BOARD_MAIN}",
                    scanner_id="syn-orch:inst1",
                    approved_scopes=approved,
                    clock=clock.now,
                    snapshot_provider=lambda: (snap1, snap2),
                    snapshot_revalidator=lambda b, t, tid: snaps.get(tid),
                    route_resolver=self._route_resolver,
                    delivery_sink=_deliver,
                    dispatcher_guard=lambda: (True, "ok"),
                )
                coord = watchdog.H1Coordinator(scan_runtime=rt)
                res = coord.scan_once(respect_cadence=False)

                self.assertTrue(res["ok"], res)
                self.assertTrue(res["scanned"], res)
                self.assertEqual(len(res["cards"]), 2)
                self.assertEqual(len(ledger.reserve_calls), 2)

                # Reserve calls keep using the scan's now_ts, not fresh_now.
                self.assertEqual(ledger.reserve_calls[0][2], scan_start)
                self.assertEqual(ledger.reserve_calls[1][2], scan_start)

                if not expect_renew:
                    self.assertEqual(
                        len(ledger.renew_calls),
                        0,
                        f"Expected no renew at {remaining_secs}s remaining, got {ledger.renew_calls}",
                    )
                    self.assertEqual(
                        ledger.reserve_calls[1][0].lease_expires_at,
                        scan_start + 300.0,
                    )
                else:
                    self.assertEqual(
                        len(ledger.renew_calls),
                        1,
                        f"Expected exactly 1 renew at {remaining_secs}s remaining",
                    )
                    _orig_lease, renew_ts, renew_res = ledger.renew_calls[0]
                    self.assertTrue(renew_res.acquired)
                    self.assertIsNotNone(renew_res.lease)
                    self.assertEqual(renew_ts, scan_start + elapsed)
                    expected_new_exp = scan_start + elapsed + 300.0
                    self.assertEqual(renew_res.lease.lease_expires_at, expected_new_exp)

                    # Renewed lease propagated to TASK_2's reserve and coord._active_lease.
                    self.assertEqual(
                        ledger.reserve_calls[1][0].lease_expires_at,
                        expected_new_exp,
                    )
                    self.assertIsNotNone(coord._active_lease)
                    self.assertEqual(coord._active_lease.lease_expires_at, expected_new_exp)

                    # Shard row in ledger reflects renewed expiry.
                    row = conn.execute(
                        "SELECT lease_expires_at FROM shards WHERE shard_id = ?",
                        (f"kmw:{BOARD_MAIN}",),
                    ).fetchone()
                    self.assertIsNotNone(row)
                    self.assertEqual(float(row[0]), expected_new_exp)

                coord.shutdown(now_ts=clock.now())

    def test_scan_stops_on_lease_lost_and_defers_remaining_cards(self) -> None:
        """Renew lease_expired, renew stale_generation, reserve-fence; zero reserves after loss; H1 skipped."""
        approved = (cp.ApprovedBoardScope(BOARD_MAIN, TENANT_A),)
        snap1 = _make_snapshot(task_id=TASK_1, started_at=BASE_TS)
        snap2 = _make_snapshot(task_id=TASK_2, started_at=BASE_TS)
        snap3 = _make_snapshot(task_id=TASK_3, started_at=BASE_TS)
        snaps = {TASK_1: snap1, TASK_2: snap2, TASK_3: snap3}

        def _make_h1_spy(name: str, clock: handoff.SyntheticClock):
            store = self._open_handoff_store(name)
            store.seed_task(
                board_id=BOARD_MAIN,
                tenant_id=TENANT_A,
                task_id=TASK_1,
                current_manual_run_id=1,
                owner_id=OWNER_A,
                status="running",
                claim_token=None,
                eligible_recipients=(RECIP_A,),
            )
            svc = _SpyHandoffService(store, clock, reminder_recipient=RECIP_A)
            scope = handoff.Scope(BOARD_MAIN, TENANT_A, TASK_1, 1)
            send_ctx = handoff.PrincipalContext(
                principal_id=OWNER_A,
                scope=scope,
                grants=frozenset({handoff.GRANT_HANDOFF_SEND}),
            )
            svc.create_handoff(
                send_ctx,
                handoff.HandoffPayload(
                    request_id="req-h1-1",
                    recipient_id=RECIP_A,
                    report_kind="intermediate",
                    summary="waiting",
                    completed="part1",
                    remaining="part2",
                    next_action="ack",
                ),
            )
            scan_ctx = handoff.PrincipalContext(
                principal_id=OWNER_A,
                scope=scope,
                grants=frozenset({handoff.GRANT_REMINDER_SCAN}),
            )
            h1_rt = watchdog.OfflineH1Runtime(
                service=svc,
                principal_resolver=lambda: scan_ctx,
            )
            return svc, h1_rt

        # 1. Renew fails with lease_expired.
        with self.subTest(variant="renew_lease_expired"):
            clock = handoff.SyntheticClock(BASE_TS + 1200)
            _, ledger = self._open_ledger("d2_loss_expired.sqlite3", scanner_lease_seconds=300.0)
            h1_svc, h1_rt = _make_h1_spy("d2_h1_expired.sqlite3", clock)

            def _deliver_exp(req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
                if req.task_id == TASK_1:
                    clock.advance(305)  # past 300s lease expiry
                return watchdog.DeliveryOutcome(
                    status="accepted",
                    receipt_id=f"rcpt-{req.task_id}",
                    send_nonce=req.send_nonce,
                )

            rt = watchdog.OfflineScanRuntime(
                ledger=ledger,
                shard_id=f"kmw:{BOARD_MAIN}",
                scanner_id="syn-orch:inst-exp",
                approved_scopes=approved,
                clock=clock.now,
                snapshot_provider=lambda: (snap1, snap2, snap3),
                snapshot_revalidator=lambda b, t, tid: snaps.get(tid),
                route_resolver=self._route_resolver,
                delivery_sink=_deliver_exp,
                dispatcher_guard=lambda: (True, "ok"),
                h1_runtimes=(h1_rt,),
            )
            coord = watchdog.H1Coordinator(scan_runtime=rt)
            res = coord.scan_once(respect_cadence=False)

            self.assertFalse(res["ok"])
            self.assertFalse(res["scanned"])
            self.assertEqual(res["code"], "lease_lost")
            self.assertEqual(res["reason"], "lease_expired")
            self.assertEqual([c["task_id"] for c in res["cards"]], [TASK_1])
            self.assertEqual(res["deferred_task_ids"], [TASK_2, TASK_3])
            self.assertEqual(len(ledger.reserve_calls), 1)  # zero reserves after loss
            self.assertEqual(res["h1"], [])
            self.assertEqual(h1_svc.scan_reminders_calls, 0)

        # 2. Renew fails with stale_generation (foreign scanner took over after TASK_1 committed).
        with self.subTest(variant="renew_stale_generation"):
            clock = handoff.SyntheticClock(BASE_TS + 1200)
            _, ledger = self._open_ledger("d2_loss_stale.sqlite3", scanner_lease_seconds=300.0)
            _, foreign_ledger = self._open_ledger(
                "d2_loss_stale.sqlite3", initialize=False, scanner_lease_seconds=300.0
            )
            h1_svc, h1_rt = _make_h1_spy("d2_h1_stale.sqlite3", clock)

            def _after_task1_stale() -> None:
                clock.advance(305)
                rec = foreign_ledger.reconcile_shard(f"kmw:{BOARD_MAIN}", now_ts=clock.now())
                self.assertTrue(rec.quiesced)
                acq2 = foreign_ledger.acquire_scanner(
                    f"kmw:{BOARD_MAIN}", "syn-foreign:inst2", now_ts=clock.now()
                )
                self.assertTrue(acq2.acquired)

            ledger.after_record_send_accepted.append(_after_task1_stale)

            def _deliver_ok(req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
                return watchdog.DeliveryOutcome(
                    status="accepted",
                    receipt_id=f"rcpt-{req.task_id}",
                    send_nonce=req.send_nonce,
                )

            rt = watchdog.OfflineScanRuntime(
                ledger=ledger,
                shard_id=f"kmw:{BOARD_MAIN}",
                scanner_id="syn-orch:inst-stale",
                approved_scopes=approved,
                clock=clock.now,
                snapshot_provider=lambda: (snap1, snap2, snap3),
                snapshot_revalidator=lambda b, t, tid: snaps.get(tid),
                route_resolver=self._route_resolver,
                delivery_sink=_deliver_ok,
                dispatcher_guard=lambda: (True, "ok"),
                h1_runtimes=(h1_rt,),
            )
            coord = watchdog.H1Coordinator(scan_runtime=rt)
            res = coord.scan_once(respect_cadence=False)

            self.assertFalse(res["ok"])
            self.assertEqual(res["code"], "lease_lost")
            self.assertEqual(res["reason"], "stale_generation")
            self.assertEqual([c["task_id"] for c in res["cards"]], [TASK_1])
            self.assertEqual(res["deferred_task_ids"], [TASK_2, TASK_3])
            self.assertEqual(len(ledger.reserve_calls), 1)
            self.assertEqual(res["h1"], [])
            self.assertEqual(h1_svc.scan_reminders_calls, 0)

        # 3. Reserve-fence variant: scanner_not_active (without triggering renew).
        with self.subTest(variant="reserve_fence_scanner_not_active"):
            clock = handoff.SyntheticClock(BASE_TS + 1200)
            _, ledger = self._open_ledger("d2_fence_inactive.sqlite3", scanner_lease_seconds=300.0)
            _, helper_ledger = self._open_ledger(
                "d2_fence_inactive.sqlite3", initialize=False, scanner_lease_seconds=300.0
            )
            h1_svc, h1_rt = _make_h1_spy("d2_h1_inactive.sqlite3", clock)
            coord_holder: list[watchdog.H1Coordinator] = []

            def _after_task1_quiesce() -> None:
                clock.advance(5)  # 295s remaining >= 270 -> renew is NOT called
                active_lease = coord_holder[0]._active_lease
                self.assertIsNotNone(active_lease)
                self.assertTrue(
                    helper_ledger.quiesce_scanner(active_lease, now_ts=clock.now())
                )

            ledger.after_record_send_accepted.append(_after_task1_quiesce)

            rt = watchdog.OfflineScanRuntime(
                ledger=ledger,
                shard_id=f"kmw:{BOARD_MAIN}",
                scanner_id="syn-orch:inst-fence1",
                approved_scopes=approved,
                clock=clock.now,
                snapshot_provider=lambda: (snap1, snap2, snap3),
                snapshot_revalidator=lambda b, t, tid: snaps.get(tid),
                route_resolver=self._route_resolver,
                delivery_sink=_deliver_ok,
                dispatcher_guard=lambda: (True, "ok"),
                h1_runtimes=(h1_rt,),
            )
            coord = watchdog.H1Coordinator(scan_runtime=rt)
            coord_holder.append(coord)
            res = coord.scan_once(respect_cadence=False)

            self.assertFalse(res["ok"])
            self.assertEqual(res["code"], "lease_lost")
            self.assertEqual(res["reason"], "scanner_not_active")
            self.assertEqual(len(ledger.renew_calls), 0)
            # TASK_1 reserved + TASK_2 fenced at reserve; zero reserves after loss (TASK_3 untouched).
            self.assertEqual([tid for _, tid, _, _ in ledger.reserve_calls], [TASK_1, TASK_2])
            self.assertEqual(ledger.reserve_calls[1][3].status, "scanner_not_active")
            self.assertIn(TASK_3, res["deferred_task_ids"])
            self.assertNotIn(TASK_1, res["deferred_task_ids"])
            self.assertEqual(res["h1"], [])
            self.assertEqual(h1_svc.scan_reminders_calls, 0)

        # 4. Reserve-fence variant: stale_generation (without triggering renew).
        with self.subTest(variant="reserve_fence_stale_generation"):
            clock = handoff.SyntheticClock(BASE_TS + 1200)
            _, ledger = self._open_ledger("d2_fence_stale.sqlite3", scanner_lease_seconds=300.0)
            _, helper_ledger = self._open_ledger(
                "d2_fence_stale.sqlite3", initialize=False, scanner_lease_seconds=300.0
            )
            h1_svc, h1_rt = _make_h1_spy("d2_h1_fence_stale.sqlite3", clock)
            coord_holder2: list[watchdog.H1Coordinator] = []

            def _after_task1_takeover() -> None:
                clock.advance(5)  # 295s remaining >= 270 -> renew is NOT called
                active_lease = coord_holder2[0]._active_lease
                self.assertIsNotNone(active_lease)
                self.assertTrue(
                    helper_ledger.quiesce_scanner(active_lease, now_ts=clock.now())
                )
                rec = helper_ledger.reconcile_shard(f"kmw:{BOARD_MAIN}", now_ts=clock.now())
                self.assertTrue(rec.quiesced)
                acq2 = helper_ledger.acquire_scanner(
                    f"kmw:{BOARD_MAIN}", "syn-foreign:inst3", now_ts=clock.now()
                )
                self.assertTrue(acq2.acquired)

            ledger.after_record_send_accepted.append(_after_task1_takeover)

            rt = watchdog.OfflineScanRuntime(
                ledger=ledger,
                shard_id=f"kmw:{BOARD_MAIN}",
                scanner_id="syn-orch:inst-fence2",
                approved_scopes=approved,
                clock=clock.now,
                snapshot_provider=lambda: (snap1, snap2, snap3),
                snapshot_revalidator=lambda b, t, tid: snaps.get(tid),
                route_resolver=self._route_resolver,
                delivery_sink=_deliver_ok,
                dispatcher_guard=lambda: (True, "ok"),
                h1_runtimes=(h1_rt,),
            )
            coord = watchdog.H1Coordinator(scan_runtime=rt)
            coord_holder2.append(coord)
            res = coord.scan_once(respect_cadence=False)

            self.assertFalse(res["ok"])
            self.assertEqual(res["code"], "lease_lost")
            self.assertEqual(res["reason"], "stale_generation")
            self.assertEqual(len(ledger.renew_calls), 0)
            self.assertEqual([tid for _, tid, _, _ in ledger.reserve_calls], [TASK_1, TASK_2])
            self.assertIn(TASK_3, res["deferred_task_ids"])
            self.assertNotIn(TASK_1, res["deferred_task_ids"])
            self.assertEqual(res["h1"], [])
            self.assertEqual(h1_svc.scan_reminders_calls, 0)

        # 5. LedgerError from renew takes existing ledger_error path.
        with self.subTest(variant="renew_ledger_error"):
            clock = handoff.SyntheticClock(BASE_TS + 1200)
            _, ledger = self._open_ledger("d2_renew_err.sqlite3", scanner_lease_seconds=300.0)

            def _deliver_trigger_err(req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
                if req.task_id == TASK_1:
                    clock.advance(40)  # 260s remaining < 270
                    ledger.raise_on_renew = el.LedgerError("simulated renew io error")
                return watchdog.DeliveryOutcome(
                    status="accepted",
                    receipt_id=f"rcpt-{req.task_id}",
                    send_nonce=req.send_nonce,
                )

            rt = watchdog.OfflineScanRuntime(
                ledger=ledger,
                shard_id=f"kmw:{BOARD_MAIN}",
                scanner_id="syn-orch:inst-err",
                approved_scopes=approved,
                clock=clock.now,
                snapshot_provider=lambda: (snap1, snap2),
                snapshot_revalidator=lambda b, t, tid: snaps.get(tid),
                route_resolver=self._route_resolver,
                delivery_sink=_deliver_trigger_err,
                dispatcher_guard=lambda: (True, "ok"),
            )
            coord = watchdog.H1Coordinator(scan_runtime=rt)
            res = coord.scan_once(respect_cadence=False)
            self.assertFalse(res["ok"])
            self.assertEqual(res["code"], "ledger_error")
            self.assertIn("simulated renew io error", res["error"])
            coord.shutdown(now_ts=clock.now())

    def test_list_task_states_is_read_only(self) -> None:
        """SQLiteHandoffStore.list_task_states(*, board_id) read-only and ordered."""
        store = self._open_handoff_store("d4_task_states.sqlite3")

        # Insert out of order across multiple tenants and boards.
        store.sync_task_state(
            BOARD_MAIN, TENANT_B, TASK_2, 2, OWNER_A, "running", None, None, (RECIP_A,)
        )
        store.sync_task_state(
            BOARD_OTHER, TENANT_A, TASK_1, 9, OWNER_B, "running", None, None, (RECIP_B,)
        )
        store.sync_task_state(
            BOARD_MAIN, TENANT_A, TASK_3, 4, OWNER_A, "paused", None, "waiting_review", ()
        )
        store.sync_task_state(
            BOARD_MAIN, TENANT_A, TASK_1, 1, OWNER_A, "running", None, None, (RECIP_A,)
        )

        changes_before = store._conn.total_changes
        rows = store.list_task_states(board_id=BOARD_MAIN)
        changes_after = store._conn.total_changes

        self.assertEqual(changes_after, changes_before)
        self.assertIsInstance(rows, tuple)
        self.assertTrue(all(isinstance(r, handoff.TaskSnapshot) for r in rows))
        self.assertEqual(
            [(r.board_id, r.tenant_id, r.task_id, r.current_manual_run_id) for r in rows],
            [
                (BOARD_MAIN, TENANT_A, TASK_1, 1),
                (BOARD_MAIN, TENANT_A, TASK_3, 4),
                (BOARD_MAIN, TENANT_B, TASK_2, 2),
            ],
        )
        # Other board excluded.
        self.assertTrue(all(r.board_id == BOARD_MAIN for r in rows))

        # Empty board returns empty tuple without writing.
        empty = store.list_task_states(board_id="board-syn-empty")
        self.assertEqual(empty, ())
        self.assertEqual(store._conn.total_changes, changes_before)

    def test_list_pending_sent_handoffs_is_grant_checked_read_only(self) -> None:
        """OfflineHandoffService.list_pending_sent_handoffs(ctx) grant-checked & read-only."""
        store = self._open_handoff_store("d4_pending_sent.sqlite3")
        clock = handoff.SyntheticClock(BASE_TS)
        svc = handoff.OfflineHandoffService(store, clock)

        # Seed run 1 with a persona and two eligible recipients.
        store.seed_task(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_A,
            task_id=TASK_1,
            current_manual_run_id=1,
            owner_id=OWNER_A,
            status="running",
            claim_token=None,
            eligible_recipients=(RECIP_A, RECIP_B),
            personas=(PERSONA_1,),
        )
        scope_r1 = handoff.Scope(BOARD_MAIN, TENANT_A, TASK_1, 1)
        send_ctx_r1 = handoff.PrincipalContext(
            principal_id=OWNER_A,
            scope=scope_r1,
            grants=frozenset({handoff.GRANT_HANDOFF_SEND}),
        )
        # Create a stale-run handoff on run 1.
        stale_res = svc.create_handoff(
            send_ctx_r1,
            handoff.HandoffPayload(
                request_id="req-run1-old",
                recipient_id=RECIP_A,
                report_kind="intermediate",
                summary="old run",
                completed="old",
                remaining="old",
                next_action="old",
            ),
        )

        # Advance to run 2.
        clock.advance(60)
        store.set_current_manual_run(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_A,
            task_id=TASK_1,
            manual_run_id=2,
        )
        scope_r2 = handoff.Scope(BOARD_MAIN, TENANT_A, TASK_1, 2)
        send_ctx_r2 = handoff.PrincipalContext(
            principal_id=OWNER_A,
            scope=scope_r2,
            grants=frozenset({handoff.GRANT_HANDOFF_SEND}),
        )
        scan_ctx_r2 = handoff.PrincipalContext(
            principal_id=OWNER_A,
            scope=scope_r2,
            grants=frozenset({handoff.GRANT_REMINDER_SCAN}),
        )
        ack_ctx_r2 = handoff.PrincipalContext(
            principal_id=RECIP_A,
            scope=scope_r2,
            grants=frozenset({handoff.GRANT_HANDOFF_ACK}),
        )

        # Create 3 handoffs on run 2: h_a (pending), h_b (acked), h_c (pending).
        h_a = svc.create_handoff(
            send_ctx_r2,
            handoff.HandoffPayload(
                request_id="req-r2-1",
                recipient_id=RECIP_A,
                report_kind="intermediate",
                summary="pending A",
                completed="done1",
                remaining="rem1",
                next_action="act1",
            ),
        )
        clock.advance(10)
        h_b = svc.create_handoff(
            send_ctx_r2,
            handoff.HandoffPayload(
                request_id="req-r2-2",
                recipient_id=RECIP_A,
                report_kind="decision",
                summary="to be acked",
                completed="done2",
                remaining="rem2",
                next_action="act2",
            ),
        )
        clock.advance(10)
        h_c = svc.create_handoff(
            send_ctx_r2,
            handoff.HandoffPayload(
                request_id="req-r2-3",
                recipient_id=RECIP_B,
                report_kind="problem",
                summary="pending B",
                completed="done3",
                remaining="rem3",
                next_action="act3",
            ),
        )
        # ACK h_b.
        clock.advance(10)
        svc.ack_handoff(
            ack_ctx_r2,
            handoff_id=h_b.handoff_id,
            origin_comment_id=h_b.comment_id,
        )

        changes_before = store._conn.total_changes
        scan_state_before = store._conn.execute(
            "SELECT COUNT(*) FROM sender_scan_state"
        ).fetchone()[0]
        attempts_before = store._conn.execute(
            "SELECT COUNT(*) FROM sender_retry_attempts"
        ).fetchone()[0]

        # ACK-only recipient principal is refused.
        with self.assertRaises(handoff.AuthorizationError):
            svc.list_pending_sent_handoffs(ack_ctx_r2)

        # Even owner with ACK-only grant is refused.
        owner_ack_only = handoff.PrincipalContext(
            principal_id=OWNER_A,
            scope=scope_r2,
            grants=frozenset({handoff.GRANT_HANDOFF_ACK}),
        )
        with self.assertRaises(handoff.AuthorizationError):
            svc.list_pending_sent_handoffs(owner_ack_only)

        # Registered persona principal is refused.
        persona_ctx = handoff.PrincipalContext(
            principal_id=PERSONA_1,
            scope=scope_r2,
            grants=frozenset({handoff.GRANT_REMINDER_SCAN}),
        )
        with self.assertRaises(handoff.ValidationError):
            svc.list_pending_sent_handoffs(persona_ctx)

        # Stale run is refused.
        with self.assertRaises(handoff.StaleRunError):
            svc.list_pending_sent_handoffs(send_ctx_r1)

        # Non-owner principal with reminder_scan grant is refused.
        non_owner_ctx = handoff.PrincipalContext(
            principal_id=OWNER_B,
            scope=scope_r2,
            grants=frozenset({handoff.GRANT_REMINDER_SCAN}),
        )
        with self.assertRaises(handoff.AuthorizationError):
            svc.list_pending_sent_handoffs(non_owner_ctx)

        # Both GRANT_HANDOFF_SEND and GRANT_REMINDER_SCAN succeed and return identical ordered tuples.
        expected_ids = sorted([h_a.handoff_id, h_c.handoff_id])
        res_scan = svc.list_pending_sent_handoffs(scan_ctx_r2)
        res_send = svc.list_pending_sent_handoffs(send_ctx_r2)

        self.assertIsInstance(res_scan, tuple)
        self.assertEqual([h.handoff_id for h in res_scan], expected_ids)
        self.assertEqual([h.handoff_id for h in res_send], expected_ids)
        self.assertNotIn(h_b.handoff_id, [h.handoff_id for h in res_scan])
        self.assertNotIn(stale_res.handoff_id, [h.handoff_id for h in res_scan])
        self.assertTrue(all(not h.acked and h.manual_run_id == 2 for h in res_scan))

        # Zero rows written (no sender_scan_state, no retry attempts).
        self.assertEqual(store._conn.total_changes, changes_before)
        self.assertEqual(
            store._conn.execute("SELECT COUNT(*) FROM sender_scan_state").fetchone()[0],
            scan_state_before,
        )
        self.assertEqual(
            store._conn.execute("SELECT COUNT(*) FROM sender_retry_attempts").fetchone()[0],
            attempts_before,
        )


if __name__ == "__main__":
    unittest.main()
