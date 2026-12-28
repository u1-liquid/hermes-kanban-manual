"""Offline durable episode deduplication, restart, and concurrency tests."""
from __future__ import annotations

import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest

import card_predicate as cp
import episode_ledger as el


BASE_TS = 1_700_000_000
SCAN_INTERVAL = 600
INACTIVITY_THRESHOLD = 900
DEFAULT_SHARD = "personal"
DEFAULT_SCOPES = frozenset({cp.ApprovedBoardScope(board_identity="personal", tenant=None)})


def _temp_base_dir() -> str:
    # Keep every temporary database strictly inside the caller-provided TMPDIR/HOME.
    base = os.environ.get("TMPDIR") or os.environ.get("HOME")
    if not base or not os.path.isdir(base):
        raise RuntimeError(f"Expected valid TMPDIR/HOME directory, got {base!r}")
    return base


def make_task(**overrides):
    data = {
        "id": "t_4a1b2c01",
        "status": "running",
        "assignee": "rory",
        "tenant": None,
        "current_run_id": 242,
        "claim_lock": "manual:rory",
        "worker_pid": None,
        "scheduled_until": None,
        "goal_mode": False,
        "workflow_template_id": None,
        "claim_expires_at": None,
        "source": None,
    }
    data.update(overrides)
    return cp.TaskRow(**data)


def make_run(**overrides):
    data = {
        "id": 242,
        "task_id": "t_4a1b2c01",
        "status": "running",
        "profile": "rory",
        "claim_lock": "manual:rory",
        "started_at": BASE_TS,
        "ended_at": None,
        "outcome": None,
        "worker_pid": None,
        "started_at_ns": None,
        "source": None,
    }
    data.update(overrides)
    return cp.RunRow(**data)


def make_comment(
    comment_id: int,
    body: str,
    *,
    created_at: int,
    author: str = "rory",
    task_id: str = "t_4a1b2c01",
    created_at_ns=None,
):
    return cp.CommentRow(
        id=comment_id,
        task_id=task_id,
        author=author,
        body=body,
        created_at=created_at,
        created_at_ns=created_at_ns,
    )


def make_snapshot(
    *,
    board_identity: str = "personal",
    tenant=None,
    task=None,
    runs=None,
    comments=(),
    unsatisfied_parents=(),
    board_archived: bool = False,
):
    task_row = make_task(tenant=tenant) if task is None else task
    run_rows = (make_run(),) if runs is None else tuple(runs)
    return cp.CardSnapshot(
        board_identity=board_identity,
        tenant=tenant,
        task=task_row,
        runs=run_rows,
        comments=tuple(comments),
        unsatisfied_parents=tuple(unsatisfied_parents),
        board_archived=board_archived,
    )


def eval_snapshot(snapshot: cp.CardSnapshot, *, now_ts: int | float) -> cp.CardDecision:
    return cp.evaluate_card_predicate(
        snapshot,
        now_ts=now_ts,
        approved_scopes=DEFAULT_SCOPES,
    )


class LedgerTestCase(unittest.TestCase):
    """Base test harness managing on-disk SQLite connections and temp-dir cleanup."""

    def setUp(self) -> None:
        self._connections: list[sqlite3.Connection] = []
        self._tmpdir = tempfile.TemporaryDirectory(
            prefix="ledger242_",
            dir=_temp_base_dir(),
        )
        # Register cleanup in LIFO order: close connections before removing temp files.
        self.addCleanup(self._tmpdir.cleanup)
        self.addCleanup(self._close_all_connections)
        self.db_path = Path(self._tmpdir.name) / "plugin_ledger.sqlite3"

    def _close_all_connections(self) -> None:
        while self._connections:
            conn = self._connections.pop()
            try:
                conn.close()
            except sqlite3.Error:
                pass

    def open_conn(
        self,
        *,
        timeout: float = 5.0,
        isolation_level: str | None = "",
        read_only: bool = False,
        journal_mode: str | None = "DELETE",
    ) -> sqlite3.Connection:
        if read_only:
            conn = sqlite3.connect(
                f"file:{self.db_path}?mode=ro",
                uri=True,
                timeout=timeout,
                isolation_level=isolation_level,
            )
        else:
            conn = sqlite3.connect(
                str(self.db_path),
                timeout=timeout,
                isolation_level=isolation_level,
            )
            if journal_mode is not None:
                # Explicitly exercise non-WAL rollback journal mode because host plugin_db does not guarantee WAL.
                conn.execute(f"PRAGMA journal_mode={journal_mode}")
        self._connections.append(conn)
        return conn

    def make_ledger(
        self,
        conn: sqlite3.Connection | None = None,
        *,
        initialize: bool = True,
        scan_interval_seconds: float = SCAN_INTERVAL,
        pre_send_lease_seconds: float = 60,
        scanner_lease_seconds: float = 300,
    ) -> tuple[sqlite3.Connection, el.EpisodeLedger]:
        target_conn = self.open_conn() if conn is None else conn
        ledger = el.EpisodeLedger(
            target_conn,
            scan_interval_seconds=scan_interval_seconds,
            pre_send_lease_seconds=pre_send_lease_seconds,
            scanner_lease_seconds=scanner_lease_seconds,
            initialize=initialize,
        )
        return target_conn, ledger

    def acquire_or_fail(
        self,
        ledger: el.EpisodeLedger,
        *,
        shard_id: str = DEFAULT_SHARD,
        scanner_id: str = "scanner-a",
        now_ts: int | float = BASE_TS,
    ) -> el.ScannerLease:
        acq = ledger.acquire_scanner(shard_id, scanner_id, now_ts=now_ts)
        self.assertTrue(acq.acquired, f"Expected scanner acquisition, got {acq}")
        self.assertIsNotNone(acq.lease)
        return acq.lease


class TestColdStartAndKeyInvariants(LedgerTestCase):
    def test_sourceless_cold_start_600s_scan_900s_inactivity_and_dedup(self) -> None:
        conn, ledger = self.make_ledger()
        # Host plugin_db returns default tuple rows; ledger must never mutate row_factory.
        self.assertIsNone(conn.row_factory)

        snap = make_snapshot()
        lease = self.acquire_or_fail(ledger, now_ts=BASE_TS)

        # Scan at 0s and 600s: below 900s inactivity threshold -> ineligible, nothing reserved.
        for scan_offset in (0, 600):
            now_ts = BASE_TS + scan_offset
            lease = self.acquire_or_fail(ledger, now_ts=now_ts)
            decision = eval_snapshot(snap, now_ts=now_ts)
            self.assertFalse(decision.eligible)
            res = ledger.reserve(lease, decision, now_ts=now_ts)
            self.assertFalse(res.reserved)
            self.assertEqual(res.status, "ineligible")

        # Scan at 900s inactivity threshold -> eligible, reserve -> revalidate -> commit sending -> accepted.
        stale_ts = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger, now_ts=stale_ts)
        decision = eval_snapshot(snap, now_ts=stale_ts)
        self.assertTrue(decision.eligible)
        self.assertEqual(decision.episode.last_novel_progress_comment_id, 0)

        res = ledger.reserve(lease, decision, now_ts=stale_ts)
        self.assertTrue(res.reserved)
        self.assertEqual(res.status, "reserved")
        self.assertIsNotNone(res.reservation)
        self.assertEqual(res.reservation.episode_key, decision.episode.key)

        fresh_decision = eval_snapshot(snap, now_ts=stale_ts + 5)
        commit = ledger.commit_sending(lease, res.reservation, fresh_decision, now_ts=stale_ts + 5)
        self.assertTrue(commit.committed)
        self.assertEqual(commit.status, "committed_sending")
        self.assertIsNotNone(commit.ticket)
        self.assertTrue(commit.ticket.send_nonce)

        outcome = ledger.record_send_accepted(
            commit.ticket,
            el.SendReceipt(send_nonce=commit.ticket.send_nonce, receipt_id="msg-1001"),
            now_ts=stale_ts + 10,
        )
        self.assertEqual(outcome.state, "accepted")

        # Subsequent 600s scan sees same episode already accepted -> no repeated ping.
        next_scan = stale_ts + SCAN_INTERVAL
        lease = self.acquire_or_fail(ledger, now_ts=next_scan)
        later_decision = eval_snapshot(snap, now_ts=next_scan)
        self.assertTrue(later_decision.eligible)
        dup = ledger.reserve(lease, later_decision, now_ts=next_scan)
        self.assertFalse(dup.reserved)
        self.assertEqual(dup.status, "already_accepted")
        self.assertIsNone(conn.row_factory)

    def test_episode_key_ignores_source_scan_time_route_heartbeat_and_release(self) -> None:
        _, ledger = self.make_ledger()
        stale_ts = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger, now_ts=stale_ts)

        # Cold source-less episode is accepted first.
        base_snap = make_snapshot(task=make_task(source=None), runs=(make_run(source=None),))
        base_dec = eval_snapshot(base_snap, now_ts=stale_ts)
        res = ledger.reserve(lease, base_dec, now_ts=stale_ts)
        self.assertTrue(res.reserved)
        commit = ledger.commit_sending(lease, res.reservation, base_dec, now_ts=stale_ts + 1)
        self.assertTrue(commit.committed)
        ledger.record_send_accepted(
            commit.ticket,
            el.SendReceipt(send_nonce=commit.ticket.send_nonce, receipt_id="rcpt-base"),
            now_ts=stale_ts + 2,
        )

        # Different source, later scan time, heartbeat comment, or wait+release without novel progress
        # must resolve to the exact same EpisodeIdentity.key and stay deduplicated.
        variants = [
            (make_snapshot(task=make_task(source="slack"), runs=(make_run(source="slack"),)), stale_ts + 600),
            (make_snapshot(task=make_task(source="a2a"), runs=(make_run(source="a2a"),)), stale_ts + 1200),
            (make_snapshot(task=make_task(source="cli"), runs=(make_run(source="cli"),)), stale_ts + 1800),
            (
                make_snapshot(
                    comments=(
                        make_comment(1, "still working heartbeat", created_at=BASE_TS + 300),
                        make_comment(2, "[manual-wait run=242 kind=user]", created_at=BASE_TS + 400),
                        make_comment(3, "[manual-release run=242] resumed", created_at=BASE_TS + 500),
                    ),
                ),
                stale_ts + 2400,
            ),
        ]
        for snap, scan_ts in variants:
            lease = self.acquire_or_fail(ledger, now_ts=scan_ts)
            dec = eval_snapshot(snap, now_ts=scan_ts)
            self.assertTrue(dec.eligible)
            self.assertEqual(dec.episode.key, base_dec.episode.key)
            dup = ledger.reserve(lease, dec, now_ts=scan_ts)
            self.assertFalse(dup.reserved)
            self.assertEqual(dup.status, "already_accepted")

    def test_replay_comment_suppressed_while_novel_progress_rearms_new_episode(self) -> None:
        _, ledger = self.make_ledger()

        # First episode anchored on novel progress comment #10.
        c10 = make_comment(10, "[manual-progress run=242] built schema migration v1", created_at=BASE_TS + 200)
        snap_ep1 = make_snapshot(comments=(c10,))
        ep1_ts = BASE_TS + 200 + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger, now_ts=ep1_ts)
        dec1 = eval_snapshot(snap_ep1, now_ts=ep1_ts)
        self.assertTrue(dec1.eligible)
        self.assertEqual(dec1.episode.last_novel_progress_comment_id, 10)

        res1 = ledger.reserve(lease, dec1, now_ts=ep1_ts)
        self.assertTrue(res1.reserved)
        commit1 = ledger.commit_sending(lease, res1.reservation, dec1, now_ts=ep1_ts + 1)
        self.assertTrue(commit1.committed)
        ledger.record_send_accepted(
            commit1.ticket,
            el.SendReceipt(send_nonce=commit1.ticket.send_nonce, receipt_id="rcpt-ep1"),
            now_ts=ep1_ts + 2,
        )

        # Replay of comment #10 evidence (even with different case/whitespace) must NOT rearm a new episode.
        c11_replay = make_comment(11, "[manual-progress run=242] BUILT   SCHEMA\nMIGRATION  V1", created_at=ep1_ts + 100)
        snap_replay = make_snapshot(comments=(c10, c11_replay))
        replay_scan_ts = ep1_ts + SCAN_INTERVAL
        lease = self.acquire_or_fail(ledger, now_ts=replay_scan_ts)
        dec_replay = eval_snapshot(snap_replay, now_ts=replay_scan_ts)
        self.assertTrue(dec_replay.eligible)
        self.assertEqual(dec_replay.episode.key, dec1.episode.key)
        res_replay = ledger.reserve(lease, dec_replay, now_ts=replay_scan_ts)
        self.assertFalse(res_replay.reserved)
        self.assertEqual(res_replay.status, "already_accepted")

        # Genuinely novel progress comment #12 creates a distinct EpisodeIdentity.key after 900s quiet.
        c12_novel = make_comment(12, "[manual-progress run=242] verified concurrent CAS tests", created_at=ep1_ts + 200)
        snap_ep2 = make_snapshot(comments=(c10, c11_replay, c12_novel))
        ep2_ts = ep1_ts + 200 + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger, now_ts=ep2_ts)
        dec2 = eval_snapshot(snap_ep2, now_ts=ep2_ts)
        self.assertTrue(dec2.eligible)
        self.assertEqual(dec2.episode.last_novel_progress_comment_id, 12)
        self.assertNotEqual(dec2.episode.key, dec1.episode.key)

        res2 = ledger.reserve(lease, dec2, now_ts=ep2_ts)
        self.assertTrue(res2.reserved)
        self.assertEqual(res2.status, "reserved")


class TestScannerShardsQuiesceAndFencing(LedgerTestCase):
    def test_single_scanner_per_shard_and_orderly_quiesce_reconcile_handoff(self) -> None:
        _, ledger = self.make_ledger()
        lease_a = self.acquire_or_fail(ledger, scanner_id="scanner-a", now_ts=BASE_TS)
        self.assertEqual(lease_a.generation, 1)

        # Competing scanner B is blocked while A holds an active unexpired lease.
        blocked_b = ledger.acquire_scanner(DEFAULT_SHARD, "scanner-b", now_ts=BASE_TS + 10)
        self.assertFalse(blocked_b.acquired)
        self.assertEqual(blocked_b.reason, "shard_busy")
        self.assertEqual(blocked_b.active_scanner_id, "scanner-a")
        self.assertEqual(blocked_b.active_generation, 1)

        # Reconcile refuses to steal an active unexpired shard before quiesce.
        premature = ledger.reconcile_shard(DEFAULT_SHARD, now_ts=BASE_TS + 15)
        self.assertFalse(premature.quiesced)
        self.assertEqual(premature.reason, "scanner_still_active")

        # Scanner A renews cleanly at the same generation.
        renewed = ledger.renew_scanner(lease_a, now_ts=BASE_TS + 20)
        self.assertTrue(renewed.acquired)
        self.assertEqual(renewed.lease.generation, 1)

        # Orderly quiesce + reconcile allows scanner B to take generation 2.
        self.assertTrue(ledger.quiesce_scanner(renewed.lease, now_ts=BASE_TS + 30))
        still_blocked = ledger.acquire_scanner(DEFAULT_SHARD, "scanner-b", now_ts=BASE_TS + 31)
        self.assertFalse(still_blocked.acquired)
        self.assertEqual(still_blocked.reason, "quiesce_and_reconcile_required")

        rec = ledger.reconcile_shard(DEFAULT_SHARD, now_ts=BASE_TS + 32)
        self.assertTrue(rec.quiesced)
        self.assertEqual(rec.reason, "quiesced")

        lease_b = self.acquire_or_fail(ledger, scanner_id="scanner-b", now_ts=BASE_TS + 33)
        self.assertEqual(lease_b.generation, 2)

        # Stale generation 1 from scanner A is fenced on renew and reserve.
        stale_renew = ledger.renew_scanner(renewed.lease, now_ts=BASE_TS + 34)
        self.assertFalse(stale_renew.acquired)
        self.assertEqual(stale_renew.reason, "stale_generation")

        stale_dec = eval_snapshot(make_snapshot(), now_ts=BASE_TS + INACTIVITY_THRESHOLD)
        stale_res = ledger.reserve(renewed.lease, stale_dec, now_ts=BASE_TS + 35)
        self.assertFalse(stale_res.reserved)
        self.assertEqual(stale_res.status, "stale_generation")

    def test_quiesce_blocks_switch_while_sending_in_flight_until_outcome(self) -> None:
        _, ledger = self.make_ledger(scanner_lease_seconds=300)
        stale_ts = BASE_TS + INACTIVITY_THRESHOLD
        lease_a = self.acquire_or_fail(ledger, scanner_id="scanner-a", now_ts=stale_ts)
        dec = eval_snapshot(make_snapshot(), now_ts=stale_ts)

        res = ledger.reserve(lease_a, dec, now_ts=stale_ts)
        self.assertTrue(res.reserved)
        commit = ledger.commit_sending(lease_a, res.reservation, dec, now_ts=stale_ts + 5)
        self.assertTrue(commit.committed)

        # Scanner A quiesces while sending I/O is still in flight and lease is unexpired.
        self.assertTrue(ledger.quiesce_scanner(lease_a, now_ts=stale_ts + 10))
        rec_busy = ledger.reconcile_shard(DEFAULT_SHARD, now_ts=stale_ts + 11)
        self.assertFalse(rec_busy.quiesced)
        self.assertEqual(rec_busy.reason, "in_flight_sending_active")

        blocked_b = ledger.acquire_scanner(DEFAULT_SHARD, "scanner-b", now_ts=stale_ts + 12)
        self.assertFalse(blocked_b.acquired)
        self.assertEqual(blocked_b.reason, "quiesce_and_reconcile_required")

        # Once A finishes recording the outcome, reconcile completes and B can take generation 2.
        outcome = ledger.record_send_accepted(
            commit.ticket,
            el.SendReceipt(send_nonce=commit.ticket.send_nonce, receipt_id="rcpt-drain"),
            now_ts=stale_ts + 15,
        )
        self.assertEqual(outcome.state, "accepted")

        rec_done = ledger.reconcile_shard(DEFAULT_SHARD, now_ts=stale_ts + 16)
        self.assertTrue(rec_done.quiesced)
        lease_b = self.acquire_or_fail(ledger, scanner_id="scanner-b", now_ts=stale_ts + 17)
        self.assertEqual(lease_b.generation, 2)

    def test_expired_scanner_crash_in_sending_requires_reconcile_and_marks_unknown(self) -> None:
        conn1, ledger1 = self.make_ledger(scanner_lease_seconds=300)
        stale_ts = BASE_TS + INACTIVITY_THRESHOLD
        lease_a = self.acquire_or_fail(ledger1, scanner_id="scanner-a", now_ts=stale_ts)
        dec = eval_snapshot(make_snapshot(), now_ts=stale_ts)

        res = ledger1.reserve(lease_a, dec, now_ts=stale_ts)
        self.assertTrue(res.reserved)
        commit = ledger1.commit_sending(lease_a, res.reservation, dec, now_ts=stale_ts + 5)
        self.assertTrue(commit.committed)
        # Simulate abrupt process crash during I/O: close connection without recording outcome.
        conn1.close()

        # Restart on a fresh connection after scanner A's 300s lease expired.
        _, ledger2 = self.make_ledger(scanner_lease_seconds=300)
        after_expiry = stale_ts + 300
        direct_b = ledger2.acquire_scanner(DEFAULT_SHARD, "scanner-b", now_ts=after_expiry)
        self.assertFalse(direct_b.acquired)
        self.assertEqual(direct_b.reason, "quiesce_and_reconcile_required")

        rec = ledger2.reconcile_shard(DEFAULT_SHARD, now_ts=after_expiry)
        self.assertTrue(rec.quiesced)
        self.assertEqual(rec.orphaned_sending_marked_unknown, (dec.episode.key,))

        lease_b = self.acquire_or_fail(ledger2, scanner_id="scanner-b", now_ts=after_expiry + 1)
        self.assertEqual(lease_b.generation, 2)

        # Orphaned sending is persisted as unknown -> no blind replay!
        replay_attempt = ledger2.reserve(lease_b, dec, now_ts=after_expiry + 2)
        self.assertFalse(replay_attempt.reserved)
        self.assertEqual(replay_attempt.status, "unresolved_unknown")

    def test_generation_fence_blocks_stale_scanner_commit_and_discards_stale_pending(self) -> None:
        _, ledger = self.make_ledger(scanner_lease_seconds=300, pre_send_lease_seconds=60)
        stale_ts = BASE_TS + INACTIVITY_THRESHOLD
        lease_a = self.acquire_or_fail(ledger, scanner_id="scanner-a", now_ts=stale_ts)
        dec = eval_snapshot(make_snapshot(), now_ts=stale_ts)

        res_a = ledger.reserve(lease_a, dec, now_ts=stale_ts)
        self.assertTrue(res_a.reserved)

        # Orderly quiesce + reconcile discards A's pending lease, then B takes generation 2.
        self.assertTrue(ledger.quiesce_scanner(lease_a, now_ts=stale_ts + 10))
        rec = ledger.reconcile_shard(DEFAULT_SHARD, now_ts=stale_ts + 11)
        self.assertTrue(rec.quiesced)
        self.assertEqual(rec.discarded_pending_keys, (dec.episode.key,))

        lease_b = self.acquire_or_fail(ledger, scanner_id="scanner-b", now_ts=stale_ts + 12)
        self.assertEqual(lease_b.generation, 2)

        # Stale scanner A attempting to commit its old reservation is fenced out.
        fenced = ledger.commit_sending(lease_a, res_a.reservation, dec, now_ts=stale_ts + 13)
        self.assertFalse(fenced.committed)
        self.assertEqual(fenced.status, "stale_generation")

        # Scanner B can cleanly reserve the episode because stale pending was discarded.
        res_b = ledger.reserve(lease_b, dec, now_ts=stale_ts + 14)
        self.assertTrue(res_b.reserved)


class TestPreSendLeaseRevalidationAndNoTxAcrossIO(LedgerTestCase):
    def test_stale_pending_discarded_when_fresh_decision_ineligible_or_changed(self) -> None:
        _, ledger = self.make_ledger()
        stale_ts = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger, now_ts=stale_ts)

        snap = make_snapshot()
        dec = eval_snapshot(snap, now_ts=stale_ts)
        res = ledger.reserve(lease, dec, now_ts=stale_ts)
        self.assertTrue(res.reserved)

        # Case 1: Fresh decision becomes ineligible (e.g. wait marker added before send).
        waiting_snap = make_snapshot(
            comments=(make_comment(1, "[manual-wait run=242 kind=user]", created_at=stale_ts + 2),),
        )
        fresh_ineligible = eval_snapshot(waiting_snap, now_ts=stale_ts + 5)
        self.assertFalse(fresh_ineligible.eligible)

        commit = ledger.commit_sending(lease, res.reservation, fresh_ineligible, now_ts=stale_ts + 5)
        self.assertFalse(commit.committed)
        self.assertEqual(commit.status, "discarded_stale_decision")
        self.assertIsNone(ledger.inspect_episode(dec.episode.key))

        # Case 2: Re-reserve, then fresh decision points to a different episode key -> discarded.
        res2 = ledger.reserve(lease, dec, now_ts=stale_ts + 10)
        self.assertTrue(res2.reserved)
        # Use an explicit post-start owner progress comment accepted by card_predicate.normalize_progress_evidence.
        other_snap = make_snapshot(
            comments=(make_comment(2, "[manual-progress run=242] fixed parser bug", created_at=BASE_TS + 100),),
        )
        fresh_different = eval_snapshot(other_snap, now_ts=BASE_TS + 100 + INACTIVITY_THRESHOLD)
        self.assertTrue(fresh_different.eligible)
        self.assertNotEqual(fresh_different.episode.key, dec.episode.key)

        commit2 = ledger.commit_sending(lease, res2.reservation, fresh_different, now_ts=stale_ts + 15)
        self.assertFalse(commit2.committed)
        self.assertEqual(commit2.status, "discarded_stale_decision")
        self.assertIsNone(ledger.inspect_episode(dec.episode.key))

    def test_expired_pending_lease_discarded_and_cannot_commit(self) -> None:
        _, ledger = self.make_ledger(pre_send_lease_seconds=60)
        stale_ts = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger, now_ts=stale_ts)
        dec = eval_snapshot(make_snapshot(), now_ts=stale_ts)

        res = ledger.reserve(lease, dec, now_ts=stale_ts)
        self.assertTrue(res.reserved)
        self.assertEqual(res.reservation.lease_expires_at, stale_ts + 60)

        # At exact expiry boundary (now_ts == lease_expires_at), pending lease is stale.
        expired_commit = ledger.commit_sending(lease, res.reservation, dec, now_ts=stale_ts + 60)
        self.assertFalse(expired_commit.committed)
        self.assertEqual(expired_commit.status, "discarded_stale_lease")
        self.assertIsNone(ledger.inspect_episode(dec.episode.key))

        # Fresh reservation immediately succeeds after discard.
        res2 = ledger.reserve(lease, dec, now_ts=stale_ts + 61)
        self.assertTrue(res2.reserved)

    def test_commit_sending_persists_unique_nonce_and_no_transaction_across_io(self) -> None:
        conn1, ledger1 = self.make_ledger()
        stale_ts = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger1, now_ts=stale_ts)

        # Use lowercase hex task IDs matching frozen card_predicate.TASK_ID_RE, and explicitly match
        # current_run_id=243 to run 243 for the second positive fixture while retaining a mismatched negative control.
        card1_id = "t_ca1d0001"
        card2_id = "t_ca1d0002"
        snap1 = make_snapshot(
            task=make_task(id=card1_id, current_run_id=242),
            runs=(make_run(id=242, task_id=card1_id),),
        )
        snap2 = make_snapshot(
            task=make_task(id=card2_id, current_run_id=243),
            runs=(make_run(id=243, task_id=card2_id),),
        )
        snap2_mismatched = make_snapshot(
            task=make_task(id=card2_id, current_run_id=242),
            runs=(make_run(id=243, task_id=card2_id),),
        )
        dec1 = eval_snapshot(snap1, now_ts=stale_ts)
        dec2 = eval_snapshot(snap2, now_ts=stale_ts)
        dec2_mismatched = eval_snapshot(snap2_mismatched, now_ts=stale_ts)
        self.assertTrue(dec1.eligible, f"Expected eligible card 1 decision, got {dec1}")
        self.assertTrue(dec2.eligible, f"Expected eligible card 2 decision, got {dec2}")
        self.assertNotEqual(dec1.episode.key, dec2.episode.key)
        self.assertFalse(dec2_mismatched.eligible)
        self.assertEqual(dec2_mismatched.reason, "current_run_mismatch")

        res1 = ledger1.reserve(lease, dec1, now_ts=stale_ts)
        self.assertTrue(res1.reserved)
        self.assertFalse(conn1.in_transaction)

        commit1 = ledger1.commit_sending(lease, res1.reservation, dec1, now_ts=stale_ts + 1)
        self.assertTrue(commit1.committed)
        self.assertFalse(conn1.in_transaction)

        # While ticket 1 is in sending (simulated I/O in progress), a separate connection can read
        # and write to the same rollback-journal DB immediately -> proves no transaction held across I/O.
        conn2, ledger2 = self.make_ledger(initialize=False)
        rec1 = ledger2.inspect_episode(dec1.episode.key)
        self.assertIsNotNone(rec1)
        self.assertEqual(rec1.state, "sending")
        self.assertEqual(rec1.send_nonce, commit1.ticket.send_nonce)

        # Mismatched current_run_id negative control must fail closed as ineligible without reserving.
        res2_mismatch = ledger2.reserve(lease, dec2_mismatched, now_ts=stale_ts + 2)
        self.assertFalse(res2_mismatch.reserved)
        self.assertEqual(res2_mismatch.status, "ineligible")

        res2 = ledger2.reserve(lease, dec2, now_ts=stale_ts + 2)
        self.assertTrue(res2.reserved)
        commit2 = ledger2.commit_sending(lease, res2.reservation, dec2, now_ts=stale_ts + 3)
        self.assertTrue(commit2.committed)
        self.assertFalse(conn2.in_transaction)
        self.assertNotEqual(commit1.ticket.send_nonce, commit2.ticket.send_nonce)


class TestRetriesLatchingAndConfigDisable(LedgerTestCase):
    def test_proven_transient_non_send_retries_1_2_4_intervals_then_latches(self) -> None:
        _, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        snap = make_snapshot()
        now_ts = BASE_TS + INACTIVITY_THRESHOLD

        expected_backoffs = (1, 2, 4)
        for attempt_idx, expected_intervals in enumerate(expected_backoffs, start=1):
            lease = self.acquire_or_fail(ledger, now_ts=now_ts)
            dec = eval_snapshot(snap, now_ts=now_ts)
            res = ledger.reserve(lease, dec, now_ts=now_ts)
            self.assertTrue(res.reserved, f"Attempt {attempt_idx} should reserve at {now_ts}")
            commit = ledger.commit_sending(lease, res.reservation, dec, now_ts=now_ts + 1)
            self.assertTrue(commit.committed)

            fail_ts = now_ts + 2
            outcome = ledger.record_transient_non_send(
                commit.ticket,
                reason=f"dns_pre_connect_err_{attempt_idx}",
                proven_non_send=True,
                now_ts=fail_ts,
            )
            self.assertEqual(outcome.state, "retry_wait")
            self.assertEqual(outcome.retry_count, attempt_idx)
            self.assertEqual(outcome.backoff_intervals, expected_intervals)
            expected_next = fail_ts + expected_intervals * SCAN_INTERVAL
            self.assertEqual(outcome.next_retry_at, expected_next)

            # Still blocked 1 second before backoff elapses.
            early_ts = expected_next - 1
            lease = self.acquire_or_fail(ledger, now_ts=early_ts)
            early_res = ledger.reserve(lease, eval_snapshot(snap, now_ts=early_ts), now_ts=early_ts)
            self.assertFalse(early_res.reserved)
            self.assertEqual(early_res.status, "retry_backoff_active")
            self.assertEqual(early_res.next_retry_at, expected_next)

            now_ts = expected_next

        # 4th attempt (after 1, 2, 4 intervals) fails -> must latch permanently without further retries.
        lease = self.acquire_or_fail(ledger, now_ts=now_ts)
        dec = eval_snapshot(snap, now_ts=now_ts)
        res = ledger.reserve(lease, dec, now_ts=now_ts)
        self.assertTrue(res.reserved)
        commit = ledger.commit_sending(lease, res.reservation, dec, now_ts=now_ts + 1)
        self.assertTrue(commit.committed)

        latched = ledger.record_transient_non_send(
            commit.ticket,
            reason="dns_pre_connect_err_4",
            proven_non_send=True,
            now_ts=now_ts + 2,
        )
        self.assertEqual(latched.state, "latched")
        self.assertEqual(latched.retry_count, 4)

        # Far future scan must remain latched and never ping again.
        later_ts = now_ts + 10 * SCAN_INTERVAL
        lease = self.acquire_or_fail(ledger, now_ts=later_ts)
        blocked = ledger.reserve(lease, eval_snapshot(snap, now_ts=later_ts), now_ts=later_ts)
        self.assertFalse(blocked.reserved)
        self.assertEqual(blocked.status, "unresolved_latched")

    def test_discarding_stale_pending_does_not_reset_retry_budget(self) -> None:
        _, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL, pre_send_lease_seconds=60)
        snap = make_snapshot()
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        # 1st failure consumes retry_count=1 (1 interval backoff).
        lease = self.acquire_or_fail(ledger, now_ts=t0)
        dec = eval_snapshot(snap, now_ts=t0)
        res1 = ledger.reserve(lease, dec, now_ts=t0)
        self.assertTrue(res1.reserved)
        c1 = ledger.commit_sending(lease, res1.reservation, dec, now_ts=t0 + 1)
        self.assertTrue(c1.committed)
        out1 = ledger.record_transient_non_send(
            c1.ticket,
            reason="transient_1",
            proven_non_send=True,
            now_ts=t0 + 2,
        )
        self.assertEqual(out1.retry_count, 1)

        # Next attempt reserves at next_retry_at, then lets its pre-send lease expire -> discarded.
        t1 = out1.next_retry_at
        lease = self.acquire_or_fail(ledger, now_ts=t1)
        res2 = ledger.reserve(lease, eval_snapshot(snap, now_ts=t1), now_ts=t1)
        self.assertTrue(res2.reserved)
        expired = ledger.commit_sending(lease, res2.reservation, eval_snapshot(snap, now_ts=t1 + 60), now_ts=t1 + 60)
        self.assertFalse(expired.committed)
        self.assertEqual(expired.status, "discarded_stale_lease")

        # Re-reserving and failing must advance to retry_count=2 (2-interval backoff), NOT reset to 1!
        lease = self.acquire_or_fail(ledger, now_ts=t1 + 61)
        res3 = ledger.reserve(lease, eval_snapshot(snap, now_ts=t1 + 61), now_ts=t1 + 61)
        self.assertTrue(res3.reserved)
        self.assertEqual(res3.reservation.retry_count, 1)
        c3 = ledger.commit_sending(lease, res3.reservation, eval_snapshot(snap, now_ts=t1 + 62), now_ts=t1 + 62)
        self.assertTrue(c3.committed)
        out2 = ledger.record_transient_non_send(
            c3.ticket,
            reason="transient_2",
            proven_non_send=True,
            now_ts=t1 + 63,
        )
        self.assertEqual(out2.retry_count, 2)
        self.assertEqual(out2.backoff_intervals, 2)

    def test_unproven_non_send_fails_closed_to_unknown_without_retry(self) -> None:
        _, ledger = self.make_ledger()
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger, now_ts=t0)
        dec = eval_snapshot(make_snapshot(), now_ts=t0)

        res = ledger.reserve(lease, dec, now_ts=t0)
        self.assertTrue(res.reserved)
        commit = ledger.commit_sending(lease, res.reservation, dec, now_ts=t0 + 1)
        self.assertTrue(commit.committed)

        outcome = ledger.record_transient_non_send(
            commit.ticket,
            reason="connection_reset_mid_write",
            proven_non_send=False,
            now_ts=t0 + 2,
        )
        self.assertEqual(outcome.state, "unknown")

        later = t0 + SCAN_INTERVAL
        lease = self.acquire_or_fail(ledger, now_ts=later)
        blocked = ledger.reserve(lease, eval_snapshot(make_snapshot(), now_ts=later), now_ts=later)
        self.assertFalse(blocked.reserved)
        self.assertEqual(blocked.status, "unresolved_unknown")

    def test_missing_auth_or_config_disables_across_restart_until_repaired(self) -> None:
        conn1, ledger1 = self.make_ledger()
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger1, now_ts=t0)
        snap = make_snapshot()
        dec = eval_snapshot(snap, now_ts=t0)

        res = ledger1.reserve(lease, dec, now_ts=t0)
        self.assertTrue(res.reserved)
        commit = ledger1.commit_sending(lease, res.reservation, dec, now_ts=t0 + 1)
        self.assertTrue(commit.committed)

        disabled_out = ledger1.record_missing_auth_or_config(
            commit.ticket,
            reason="missing_webhook_token",
            now_ts=t0 + 2,
            proven_non_send=True,
        )
        self.assertIsNotNone(disabled_out)
        self.assertEqual(disabled_out.state, "deferred_disabled")
        conn1.close()

        # Reopen from disk: disabled state must persist across restart and block reservations.
        _, ledger2 = self.make_ledger()
        diag = ledger2.diagnostics()
        self.assertTrue(diag.disabled)
        self.assertEqual(diag.disabled_reason, "missing_webhook_token")

        t1 = t0 + SCAN_INTERVAL
        rec = ledger2.reconcile_shard(DEFAULT_SHARD, now_ts=t1)
        self.assertTrue(rec.quiesced)
        lease2 = self.acquire_or_fail(ledger2, scanner_id="scanner-b", now_ts=t1 + 1)
        blocked = ledger2.reserve(lease2, eval_snapshot(snap, now_ts=t1 + 1), now_ts=t1 + 1)
        self.assertFalse(blocked.reserved)
        self.assertEqual(blocked.status, "disabled_missing_config")

        # Repair config -> reservations resume cleanly without having burned retry budget.
        self.assertTrue(
            ledger2.repair_config(operator="ops-user", note="restored webhook secret", now_ts=t1 + 10)
        )
        self.assertFalse(ledger2.diagnostics().disabled)
        resumed = ledger2.reserve(lease2, eval_snapshot(snap, now_ts=t1 + 11), now_ts=t1 + 11)
        self.assertTrue(resumed.reserved)
        self.assertEqual(resumed.reservation.retry_count, 0)


class TestAmbiguityRestartPersistenceAndReconciliation(LedgerTestCase):
    def test_timeout_cancel_malformed_absent_receipt_and_accepted_persist_across_restart(self) -> None:
        conn1, ledger1 = self.make_ledger()
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger1, now_ts=t0)

        # Lowercase hex task IDs satisfy frozen card_predicate.TASK_ID_RE.
        cases = [
            ("t_0301a001", 301, "timeout"),
            ("t_0302a002", 302, "cancel"),
            ("t_0303a003", 303, "absent_receipt"),
            ("t_0304a004", 304, "malformed_receipt"),
            ("t_0305a005", 305, "wrong_nonce"),
            ("t_0306a006", 306, "accepted"),
        ]
        decisions = {}
        for task_id, run_id, mode in cases:
            snap = make_snapshot(task=make_task(id=task_id, current_run_id=run_id), runs=(make_run(id=run_id, task_id=task_id),))
            dec = eval_snapshot(snap, now_ts=t0)
            self.assertTrue(dec.eligible, f"Expected eligible decision for {mode}, got {dec}")
            decisions[mode] = (snap, dec)

            res = ledger1.reserve(lease, dec, now_ts=t0)
            self.assertTrue(res.reserved)
            commit = ledger1.commit_sending(lease, res.reservation, dec, now_ts=t0 + 1)
            self.assertTrue(commit.committed)
            ticket = commit.ticket

            if mode == "timeout":
                out = ledger1.record_send_unknown(ticket, reason="http_timeout", now_ts=t0 + 5)
                self.assertEqual(out.state, "unknown")
            elif mode == "cancel":
                out = ledger1.record_send_unknown(ticket, reason="task_cancelled", now_ts=t0 + 5)
                self.assertEqual(out.state, "unknown")
            elif mode == "absent_receipt":
                out = ledger1.record_send_accepted(ticket, None, now_ts=t0 + 5)
                self.assertEqual(out.state, "unknown")
            elif mode == "malformed_receipt":
                out = ledger1.record_send_accepted(
                    ticket,
                    el.SendReceipt(send_nonce=ticket.send_nonce, receipt_id="   ", malformed=False),
                    now_ts=t0 + 5,
                )
                self.assertEqual(out.state, "unknown")
            elif mode == "wrong_nonce":
                out = ledger1.record_send_accepted(
                    ticket,
                    el.SendReceipt(send_nonce="wrong-nonce", receipt_id="rcpt-999"),
                    now_ts=t0 + 5,
                )
                self.assertEqual(out.state, "unknown")
            elif mode == "accepted":
                out = ledger1.record_send_accepted(
                    ticket,
                    el.SendReceipt(send_nonce=ticket.send_nonce, receipt_id="rcpt-ok-306"),
                    now_ts=t0 + 5,
                )
                self.assertEqual(out.state, "accepted")

        # Clean quiesce + close connection to simulate full restart from disk.
        self.assertTrue(ledger1.quiesce_scanner(lease, now_ts=t0 + 10))
        self.assertTrue(ledger1.reconcile_shard(DEFAULT_SHARD, now_ts=t0 + 11).quiesced)
        conn1.close()

        _, ledger2 = self.make_ledger()
        t1 = t0 + 20
        lease2 = self.acquire_or_fail(ledger2, scanner_id="scanner-restarted", now_ts=t1)
        for mode, (snap, _) in decisions.items():
            res = ledger2.reserve(lease2, eval_snapshot(snap, now_ts=t1), now_ts=t1)
            self.assertFalse(res.reserved, f"Mode {mode} must not blind-replay after restart")
            expected_status = "already_accepted" if mode == "accepted" else "unresolved_unknown"
            self.assertEqual(res.status, expected_status, f"Unexpected status for {mode}")

    def test_manual_reconciliation_for_ambiguity_accepted_suppressed_and_allow_retry(self) -> None:
        _, ledger = self.make_ledger()
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger, now_ts=t0)

        snaps = {}
        keys = {}
        # Lowercase hex task IDs satisfy frozen card_predicate.TASK_ID_RE.
        for name, task_id, run_id in (
            ("acc", "t_0401a001", 401),
            ("sup", "t_0402a002", 402),
            ("retry", "t_0403a003", 403),
        ):
            snap = make_snapshot(task=make_task(id=task_id, current_run_id=run_id), runs=(make_run(id=run_id, task_id=task_id),))
            dec = eval_snapshot(snap, now_ts=t0)
            self.assertTrue(dec.eligible, f"Expected eligible decision for {name}, got {dec}")
            snaps[name] = snap
            keys[name] = dec.episode.key
            res = ledger.reserve(lease, dec, now_ts=t0)
            self.assertTrue(res.reserved)
            commit = ledger.commit_sending(lease, res.reservation, dec, now_ts=t0 + 1)
            self.assertTrue(commit.committed)
            ledger.record_send_unknown(commit.ticket, reason="ambiguous_eof", now_ts=t0 + 2)

        # 1. Reconcile as accepted -> blocks future pings and cannot be overwritten again.
        r_acc = ledger.reconcile_episode_manually(
            keys["acc"],
            resolution="accepted",
            operator="rebecca",
            note="verified message arrived in Slack",
            receipt_id="slack-ts-1",
            now_ts=t0 + 10,
        )
        self.assertTrue(r_acc.reconciled)
        self.assertEqual(r_acc.new_state, "accepted")
        overwrite = ledger.reconcile_episode_manually(
            keys["acc"],
            resolution="allow_retry",
            operator="rebecca",
            note="should fail",
            now_ts=t0 + 11,
        )
        self.assertFalse(overwrite.reconciled)

        # 2. Reconcile as suppressed -> resolved without ping.
        r_sup = ledger.reconcile_episode_manually(
            keys["sup"],
            resolution="suppressed",
            operator="rebecca",
            note="duplicate manual followup already handled",
            now_ts=t0 + 12,
        )
        self.assertTrue(r_sup.reconciled)
        self.assertEqual(r_sup.new_state, "reconciled_suppressed")
        sup_res = ledger.reserve(lease, eval_snapshot(snaps["sup"], now_ts=t0 + 15), now_ts=t0 + 15)
        self.assertFalse(sup_res.reserved)
        self.assertEqual(sup_res.status, "already_reconciled")

        # 3. Reconcile as allow_retry -> operator proved non-delivery; next scan can reserve cleanly.
        r_retry = ledger.reconcile_episode_manually(
            keys["retry"],
            resolution="allow_retry",
            operator="rebecca",
            note="confirmed gateway never received request",
            now_ts=t0 + 13,
        )
        self.assertTrue(r_retry.reconciled)
        retry_res = ledger.reserve(lease, eval_snapshot(snaps["retry"], now_ts=t0 + 15), now_ts=t0 + 15)
        self.assertTrue(retry_res.reserved)


class TestDiagnosticsAndNoPruningUnresolved(LedgerTestCase):
    def test_unresolved_surfaced_after_two_further_stalled_scans_via_readonly_diagnostics(self) -> None:
        _, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger, now_ts=t0)
        snap = make_snapshot()
        dec0 = eval_snapshot(snap, now_ts=t0)

        # Scan 0: episode enters unknown at t0 + 30 (offset simulates timeout after scan start).
        res = ledger.reserve(lease, dec0, now_ts=t0)
        self.assertTrue(res.reserved)
        commit = ledger.commit_sending(lease, res.reservation, dec0, now_ts=t0 + 5)
        self.assertTrue(commit.committed)
        ledger.record_send_unknown(commit.ticket, reason="gateway_timeout", now_ts=t0 + 30)

        ro_conn = self.open_conn(read_only=True, journal_mode=None)
        diag0 = el.read_diagnostics(ro_conn)
        self.assertEqual(len(diag0.all_unresolved), 1)
        self.assertEqual(diag0.all_unresolved[0].stalled_scans_since_unresolved, 0)
        self.assertFalse(diag0.all_unresolved[0].surfaced)
        self.assertEqual(diag0.surfaced_unresolved, ())

        # Same-interval re-poll (+100s) must NOT falsely advance stalled scan count.
        same_interval = ledger.reserve(lease, eval_snapshot(snap, now_ts=t0 + 100), now_ts=t0 + 100)
        self.assertFalse(same_interval.reserved)
        self.assertEqual(same_interval.status, "unresolved_unknown")
        self.assertEqual(same_interval.stalled_scans_since_unresolved, 0)

        # Further stalled scan #1 (+600s from Scan 0): count=1, still not surfaced, no ping.
        t1 = t0 + SCAN_INTERVAL
        lease = self.acquire_or_fail(ledger, now_ts=t1)
        scan1 = ledger.reserve(lease, eval_snapshot(snap, now_ts=t1), now_ts=t1)
        self.assertFalse(scan1.reserved)
        self.assertEqual(scan1.status, "unresolved_unknown")
        self.assertEqual(scan1.stalled_scans_since_unresolved, 1)

        diag1 = el.read_diagnostics(ro_conn)
        self.assertEqual(diag1.surfaced_unresolved, ())
        self.assertEqual(diag1.all_unresolved[0].stalled_scans_since_unresolved, 1)

        # Further stalled scan #2 (+1200s from Scan 0): count=2 -> surfaced via read-only diagnostics, still no ping!
        t2 = t0 + 2 * SCAN_INTERVAL
        lease = self.acquire_or_fail(ledger, now_ts=t2)
        scan2 = ledger.reserve(lease, eval_snapshot(snap, now_ts=t2), now_ts=t2)
        self.assertFalse(scan2.reserved)
        self.assertEqual(scan2.status, "unresolved_unknown")
        self.assertEqual(scan2.stalled_scans_since_unresolved, 2)

        diag2 = el.read_diagnostics(ro_conn)
        self.assertEqual(len(diag2.surfaced_unresolved), 1)
        surfaced = diag2.surfaced_unresolved[0]
        self.assertEqual(surfaced.episode_key, dec0.episode.key)
        self.assertEqual(surfaced.state, "unknown")
        self.assertEqual(surfaced.stalled_scans_since_unresolved, 2)
        self.assertTrue(surfaced.surfaced)

    def test_prune_resolved_never_prunes_unresolved_episodes(self) -> None:
        _, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        # 1. latched (MUST NOT be pruned); drive retries first while no sending/pending rows are in flight.
        lat_snap = make_snapshot(
            task=make_task(id="t_0507a007", current_run_id=507),
            runs=(make_run(id=507, task_id="t_0507a007"),),
        )
        lat_ts = t0
        k_lat = ""
        for attempt in range(4):
            lat_lease = self.acquire_or_fail(ledger, now_ts=lat_ts)
            lat_dec = eval_snapshot(lat_snap, now_ts=lat_ts)
            self.assertTrue(lat_dec.eligible)
            k_lat = lat_dec.episode.key
            lat_res = ledger.reserve(lat_lease, lat_dec, now_ts=lat_ts)
            self.assertTrue(lat_res.reserved)
            lat_com = ledger.commit_sending(lat_lease, lat_res.reservation, lat_dec, now_ts=lat_ts + 1)
            self.assertTrue(lat_com.committed)
            lat_out = ledger.record_transient_non_send(
                lat_com.ticket,
                reason=f"transient_{attempt + 1}",
                proven_non_send=True,
                now_ts=lat_ts + 2,
            )
            if lat_out.next_retry_at is not None:
                lat_ts = lat_out.next_retry_at
        self.assertEqual(ledger.inspect_episode(k_lat).state, "latched")

        t_base = lat_ts + 10
        lease = self.acquire_or_fail(ledger, now_ts=t_base)

        def create_episode(task_id: str, run_id: int):
            snap = make_snapshot(task=make_task(id=task_id, current_run_id=run_id), runs=(make_run(id=run_id, task_id=task_id),))
            dec = eval_snapshot(snap, now_ts=t_base)
            self.assertTrue(dec.eligible, f"Expected eligible decision for {task_id}, got {dec}")
            res = ledger.reserve(lease, dec, now_ts=t_base)
            self.assertTrue(res.reserved)
            return dec.episode.key, res.reservation, dec, snap

        # 2. accepted (dedup identity MUST be preserved; no age-only deletion/rearming)
        k_acc, r_acc, d_acc, _ = create_episode("t_0501a001", 501)
        c_acc = ledger.commit_sending(lease, r_acc, d_acc, now_ts=t_base + 1)
        self.assertTrue(c_acc.committed)
        ledger.record_send_accepted(c_acc.ticket, el.SendReceipt(c_acc.ticket.send_nonce, "rcpt-501"), now_ts=t_base + 2)

        # 3. reconciled_suppressed (dedup identity MUST be preserved; no age-only deletion/rearming)
        k_sup, r_sup, d_sup, _ = create_episode("t_0502a002", 502)
        c_sup = ledger.commit_sending(lease, r_sup, d_sup, now_ts=t_base + 1)
        self.assertTrue(c_sup.committed)
        ledger.record_send_unknown(c_sup.ticket, reason="timeout", now_ts=t_base + 2)
        ledger.reconcile_episode_manually(k_sup, resolution="suppressed", operator="ops", note="done", now_ts=t_base + 3)

        # 4. unknown (MUST NOT be pruned)
        k_unk, r_unk, d_unk, _ = create_episode("t_0503a003", 503)
        c_unk = ledger.commit_sending(lease, r_unk, d_unk, now_ts=t_base + 1)
        self.assertTrue(c_unk.committed)
        ledger.record_send_unknown(c_unk.ticket, reason="timeout", now_ts=t_base + 2)

        # 5. retry_wait (MUST NOT be pruned)
        k_ret, r_ret, d_ret, _ = create_episode("t_0504a004", 504)
        c_ret = ledger.commit_sending(lease, r_ret, d_ret, now_ts=t_base + 1)
        self.assertTrue(c_ret.committed)
        ledger.record_transient_non_send(c_ret.ticket, reason="transient", proven_non_send=True, now_ts=t_base + 2)

        # 6. sending (MUST NOT be pruned)
        k_snd, r_snd, d_snd, _ = create_episode("t_0505a005", 505)
        c_snd = ledger.commit_sending(lease, r_snd, d_snd, now_ts=t_base + 1)
        self.assertTrue(c_snd.committed)

        # 7. pending (MUST NOT be pruned)
        k_pnd, _, _, _ = create_episode("t_0506a006", 506)

        far_future = t_base + 1_000_000
        pruned = ledger.prune_resolved(older_than_ts=far_future, now_ts=far_future)
        # Age-only deletion is forbidden because deleting accepted/suppressed dedup rows would rearm stalled cards.
        self.assertEqual(pruned.pruned_count, 0)
        self.assertGreaterEqual(pruned.preserved_unresolved_count, 5)

        acc_rec = ledger.inspect_episode(k_acc)
        self.assertIsNotNone(acc_rec)
        self.assertEqual(acc_rec.state, "accepted")
        sup_rec = ledger.inspect_episode(k_sup)
        self.assertIsNotNone(sup_rec)
        self.assertEqual(sup_rec.state, "reconciled_suppressed")
        for kept in (k_unk, k_ret, k_snd, k_pnd, k_lat):
            self.assertIsNotNone(ledger.inspect_episode(kept), f"Unresolved/active episode {kept} was pruned")

    def test_long_stall_after_elapsed_time_maintenance_and_reopen_preserves_dedup_and_allows_new_episode(self) -> None:
        conn1, ledger1 = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL, scanner_lease_seconds=300)
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease1 = self.acquire_or_fail(ledger1, scanner_id="scanner-before", now_ts=t0)

        snap_acc = make_snapshot(
            task=make_task(id="t_0601a001", current_run_id=601),
            runs=(make_run(id=601, task_id="t_0601a001"),),
        )
        snap_sup = make_snapshot(
            task=make_task(id="t_0602a002", current_run_id=602),
            runs=(make_run(id=602, task_id="t_0602a002"),),
        )
        dec_acc_t0 = eval_snapshot(snap_acc, now_ts=t0)
        dec_sup_t0 = eval_snapshot(snap_sup, now_ts=t0)
        self.assertTrue(dec_acc_t0.eligible)
        self.assertTrue(dec_sup_t0.eligible)

        # Accept episode A.
        res_acc = ledger1.reserve(lease1, dec_acc_t0, now_ts=t0)
        self.assertTrue(res_acc.reserved)
        com_acc = ledger1.commit_sending(lease1, res_acc.reservation, dec_acc_t0, now_ts=t0 + 1)
        self.assertTrue(com_acc.committed)
        out_acc = ledger1.record_send_accepted(
            com_acc.ticket,
            el.SendReceipt(send_nonce=com_acc.ticket.send_nonce, receipt_id="rcpt-long-601"),
            now_ts=t0 + 2,
        )
        self.assertEqual(out_acc.state, "accepted")

        # Mark episode B unknown, then manually reconcile as suppressed.
        res_sup = ledger1.reserve(lease1, dec_sup_t0, now_ts=t0 + 3)
        self.assertTrue(res_sup.reserved)
        com_sup = ledger1.commit_sending(lease1, res_sup.reservation, dec_sup_t0, now_ts=t0 + 4)
        self.assertTrue(com_sup.committed)
        out_unk = ledger1.record_send_unknown(com_sup.ticket, reason="timeout_long_stall", now_ts=t0 + 5)
        self.assertEqual(out_unk.state, "unknown")
        rec_sup = ledger1.reconcile_episode_manually(
            dec_sup_t0.episode.key,
            resolution="suppressed",
            operator="rebecca",
            note="handled out of band",
            now_ts=t0 + 6,
        )
        self.assertTrue(rec_sup.reconciled)
        self.assertEqual(rec_sup.new_state, "reconciled_suppressed")

        # Advance far in time, run maintenance, quiesce/reconcile shard, and close connection to reopen from disk.
        long_stall_ts = t0 + 100 * SCAN_INTERVAL
        maint = ledger1.prune_resolved(older_than_ts=long_stall_ts, now_ts=long_stall_ts)
        self.assertEqual(maint.pruned_count, 0)
        rec_shard = ledger1.reconcile_shard(DEFAULT_SHARD, now_ts=long_stall_ts + 1)
        self.assertTrue(rec_shard.quiesced)
        conn1.close()

        # Reopen from disk with a fresh valid scanner on generation 2.
        _, ledger2 = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL, scanner_lease_seconds=300)
        reopen_ts = long_stall_ts + SCAN_INTERVAL
        lease2 = self.acquire_or_fail(ledger2, scanner_id="scanner-after", now_ts=reopen_ts)
        self.assertEqual(lease2.generation, 2)

        # Unchanged due keys for accepted and suppressed episodes must NOT reserve a second time.
        dec_acc_later = eval_snapshot(snap_acc, now_ts=reopen_ts)
        self.assertTrue(dec_acc_later.eligible)
        self.assertEqual(dec_acc_later.episode.key, dec_acc_t0.episode.key)
        res_acc_again = ledger2.reserve(lease2, dec_acc_later, now_ts=reopen_ts)
        self.assertFalse(res_acc_again.reserved)
        self.assertEqual(res_acc_again.status, "already_accepted")

        dec_sup_later = eval_snapshot(snap_sup, now_ts=reopen_ts)
        self.assertTrue(dec_sup_later.eligible)
        self.assertEqual(dec_sup_later.episode.key, dec_sup_t0.episode.key)
        res_sup_again = ledger2.reserve(lease2, dec_sup_later, now_ts=reopen_ts)
        self.assertFalse(res_sup_again.reserved)
        self.assertEqual(res_sup_again.status, "already_reconciled")

        # Positive controls: the fresh scanner CAN reserve a genuinely new episode (both novel progress
        # on the previously accepted card and a distinct stalled card).
        novel_comment = make_comment(
            77,
            "[manual-progress run=601] verified schema patch",
            created_at=reopen_ts - INACTIVITY_THRESHOLD,
            task_id="t_0601a001",
        )
        snap_acc_novel = make_snapshot(
            task=make_task(id="t_0601a001", current_run_id=601),
            runs=(make_run(id=601, task_id="t_0601a001"),),
            comments=(novel_comment,),
        )
        dec_acc_novel = eval_snapshot(snap_acc_novel, now_ts=reopen_ts)
        self.assertTrue(dec_acc_novel.eligible)
        self.assertNotEqual(dec_acc_novel.episode.key, dec_acc_t0.episode.key)
        res_acc_novel = ledger2.reserve(lease2, dec_acc_novel, now_ts=reopen_ts)
        self.assertTrue(res_acc_novel.reserved)
        self.assertEqual(res_acc_novel.status, "reserved")

        snap_new_card = make_snapshot(
            task=make_task(id="t_0603a003", current_run_id=603),
            runs=(make_run(id=603, task_id="t_0603a003"),),
        )
        dec_new_card = eval_snapshot(snap_new_card, now_ts=reopen_ts)
        self.assertTrue(dec_new_card.eligible)
        res_new_card = ledger2.reserve(lease2, dec_new_card, now_ts=reopen_ts)
        self.assertTrue(res_new_card.reserved)
        self.assertEqual(res_new_card.status, "reserved")


class TestConcurrentCompetingConnections(LedgerTestCase):
    def test_concurrent_scanner_acquisition_single_winner(self) -> None:
        # Initialize schema once before competing connections race.
        self.make_ledger()
        barrier = threading.Barrier(2)
        results: list[el.ScannerAcquireResult] = []
        errors: list[BaseException] = []
        lock = threading.Lock()

        def worker(scanner_id: str) -> None:
            conn = sqlite3.connect(str(self.db_path), timeout=5.0)
            try:
                ledger = el.EpisodeLedger(conn, initialize=False)
                barrier.wait(timeout=3.0)
                res = ledger.acquire_scanner(DEFAULT_SHARD, scanner_id, now_ts=BASE_TS)
                with lock:
                    results.append(res)
            except BaseException as exc:  # pragma: no cover - captured for assertion
                with lock:
                    errors.append(exc)
            finally:
                conn.close()

        threads = [
            threading.Thread(target=worker, args=("scanner-1",)),
            threading.Thread(target=worker, args=("scanner-2",)),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5.0)
            self.assertFalse(t.is_alive(), "Concurrent worker thread timed out")

        self.assertEqual(errors, [])
        self.assertEqual(len(results), 2)
        winners = [r for r in results if r.acquired]
        losers = [r for r in results if not r.acquired]
        self.assertEqual(len(winners), 1)
        self.assertEqual(len(losers), 1)
        self.assertEqual(winners[0].lease.generation, 1)
        self.assertEqual(losers[0].reason, "shard_busy")

    def test_concurrent_cas_reservation_single_winner(self) -> None:
        _, setup_ledger = self.make_ledger()
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(setup_ledger, now_ts=t0)
        dec = eval_snapshot(make_snapshot(), now_ts=t0)

        barrier = threading.Barrier(2)
        results: list[el.ReserveResult] = []
        errors: list[BaseException] = []
        lock = threading.Lock()

        def worker() -> None:
            conn = sqlite3.connect(str(self.db_path), timeout=5.0)
            try:
                ledger = el.EpisodeLedger(conn, initialize=False)
                barrier.wait(timeout=3.0)
                res = ledger.reserve(lease, dec, now_ts=t0)
                with lock:
                    results.append(res)
            except BaseException as exc:  # pragma: no cover - captured for assertion
                with lock:
                    errors.append(exc)
            finally:
                conn.close()

        threads = [threading.Thread(target=worker), threading.Thread(target=worker)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5.0)
            self.assertFalse(t.is_alive(), "Concurrent reserve worker timed out")

        self.assertEqual(errors, [])
        self.assertEqual(len(results), 2)
        winners = [r for r in results if r.reserved]
        losers = [r for r in results if not r.reserved]
        self.assertEqual(len(winners), 1)
        self.assertEqual(len(losers), 1)
        self.assertEqual(losers[0].status, "already_pending")

    def test_concurrent_commit_sending_single_winner_no_double_send(self) -> None:
        _, setup_ledger = self.make_ledger()
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(setup_ledger, now_ts=t0)
        dec = eval_snapshot(make_snapshot(), now_ts=t0)
        res = setup_ledger.reserve(lease, dec, now_ts=t0)
        self.assertTrue(res.reserved)

        barrier = threading.Barrier(2)
        results: list[el.CommitSendResult] = []
        errors: list[BaseException] = []
        lock = threading.Lock()

        def worker() -> None:
            conn = sqlite3.connect(str(self.db_path), timeout=5.0)
            try:
                ledger = el.EpisodeLedger(conn, initialize=False)
                barrier.wait(timeout=3.0)
                commit = ledger.commit_sending(lease, res.reservation, dec, now_ts=t0 + 1)
                with lock:
                    results.append(commit)
            except BaseException as exc:  # pragma: no cover - captured for assertion
                with lock:
                    errors.append(exc)
            finally:
                conn.close()

        threads = [threading.Thread(target=worker), threading.Thread(target=worker)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5.0)
            self.assertFalse(t.is_alive(), "Concurrent commit worker timed out")

        self.assertEqual(errors, [])
        self.assertEqual(len(results), 2)
        winners = [r for r in results if r.committed]
        losers = [r for r in results if not r.committed]
        self.assertEqual(len(winners), 1)
        self.assertEqual(len(losers), 1)
        self.assertEqual(losers[0].status, "reservation_mismatch")

    def test_concurrent_expired_lease_commit_vs_fresh_reserve_no_double_send(self) -> None:
        _, setup_ledger = self.make_ledger(pre_send_lease_seconds=60)
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(setup_ledger, now_ts=t0)
        dec = eval_snapshot(make_snapshot(), now_ts=t0)
        res = setup_ledger.reserve(lease, dec, now_ts=t0)
        self.assertTrue(res.reserved)

        barrier = threading.Barrier(2)
        commit_holder: list[el.CommitSendResult] = []
        reserve_holder: list[el.ReserveResult] = []
        errors: list[BaseException] = []
        lock = threading.Lock()
        expiry_ts = t0 + 60

        def stale_committer() -> None:
            conn = sqlite3.connect(str(self.db_path), timeout=5.0)
            try:
                ledger = el.EpisodeLedger(conn, initialize=False, pre_send_lease_seconds=60)
                barrier.wait(timeout=3.0)
                c = ledger.commit_sending(lease, res.reservation, dec, now_ts=expiry_ts)
                with lock:
                    commit_holder.append(c)
            except BaseException as exc:  # pragma: no cover - captured for assertion
                with lock:
                    errors.append(exc)
            finally:
                conn.close()

        def fresh_reserver() -> None:
            conn = sqlite3.connect(str(self.db_path), timeout=5.0)
            try:
                ledger = el.EpisodeLedger(conn, initialize=False, pre_send_lease_seconds=60)
                barrier.wait(timeout=3.0)
                r = ledger.reserve(lease, dec, now_ts=expiry_ts)
                with lock:
                    reserve_holder.append(r)
            except BaseException as exc:  # pragma: no cover - captured for assertion
                with lock:
                    errors.append(exc)
            finally:
                conn.close()

        t_commit = threading.Thread(target=stale_committer)
        t_reserve = threading.Thread(target=fresh_reserver)
        t_commit.start()
        t_reserve.start()
        t_commit.join(timeout=5.0)
        t_reserve.join(timeout=5.0)
        self.assertFalse(t_commit.is_alive())
        self.assertFalse(t_reserve.is_alive())

        self.assertEqual(errors, [])
        self.assertEqual(len(commit_holder), 1)
        self.assertEqual(len(reserve_holder), 1)
        # Regardless of scheduling order, the expired reservation must NEVER enter sending.
        self.assertFalse(commit_holder[0].committed)
        self.assertIn(commit_holder[0].status, ("discarded_stale_lease", "reservation_mismatch"))
        self.assertTrue(reserve_holder[0].reserved)


class TestFailClosedUnavailableAndInconsistentLedger(LedgerTestCase):
    def test_closed_readonly_locked_and_non_connection_fail_closed(self) -> None:
        # Non-connection input fails closed.
        with self.assertRaises(el.LedgerUnavailableError):
            el.EpisodeLedger(None)  # type: ignore[arg-type]

        # Closed connection fails closed.
        closed_conn = self.open_conn()
        closed_conn.close()
        with self.assertRaises(el.LedgerUnavailableError):
            el.EpisodeLedger(closed_conn)

        # Initialize DB, then attempt write on a read-only connection -> fails closed.
        self.make_ledger()
        ro_conn = self.open_conn(read_only=True, journal_mode=None)
        with self.assertRaises(el.LedgerUnavailableError):
            el.EpisodeLedger(ro_conn, initialize=True)

        ro_ledger = el.EpisodeLedger(ro_conn, initialize=False)
        with self.assertRaises(el.LedgerUnavailableError):
            ro_ledger.acquire_scanner(DEFAULT_SHARD, "scanner-ro", now_ts=BASE_TS)

        # Exclusive lock held by another connection + zero-timeout connection -> immediate fail closed.
        lock_conn = self.open_conn(isolation_level=None)
        lock_conn.execute("BEGIN EXCLUSIVE")
        try:
            blocked_conn = self.open_conn(timeout=0.0, journal_mode=None)
            blocked_ledger = el.EpisodeLedger(blocked_conn, initialize=False)
            with self.assertRaises(el.LedgerUnavailableError):
                blocked_ledger.acquire_scanner(DEFAULT_SHARD, "scanner-locked", now_ts=BASE_TS)
        finally:
            if lock_conn.in_transaction:
                lock_conn.execute("ROLLBACK")

    def test_open_caller_transaction_and_corrupted_schema_or_rows_fail_closed(self) -> None:
        conn, ledger = self.make_ledger()
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger, now_ts=t0)
        dec = eval_snapshot(make_snapshot(), now_ts=t0)

        # Pre-existing uncommitted caller transaction must fail closed instead of piggybacking.
        conn.execute("BEGIN")
        try:
            with self.assertRaises(el.LedgerInconsistentError):
                ledger.reserve(lease, dec, now_ts=t0)
        finally:
            if conn.in_transaction:
                conn.rollback()

        # Clock regression between reserve and commit_sending fails closed.
        res = ledger.reserve(lease, dec, now_ts=t0)
        self.assertTrue(res.reserved)
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.commit_sending(lease, res.reservation, dec, now_ts=t0 - 1)

        # Corrupt episode row: state='sending' without send_nonce fails closed.
        conn.execute(
            "UPDATE episodes SET state = 'sending', send_nonce = NULL WHERE episode_key = ?",
            (dec.episode.key,),
        )
        conn.commit()
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.reserve(lease, dec, now_ts=t0 + 10)
        with self.assertRaises(el.LedgerInconsistentError):
            el.read_diagnostics(conn)

        # Corrupt episode row: mismatched identity column vs episode_key fails closed.
        conn.execute(
            "UPDATE episodes SET state = 'accepted', receipt_id = 'r1', task_id = 'tampered' WHERE episode_key = ?",
            (dec.episode.key,),
        )
        conn.commit()
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.inspect_episode(dec.episode.key)

        # Tampered schema_version fails closed on reopen/initialize and diagnostics.
        conn.execute("UPDATE ledger_meta SET value = '999' WHERE key = 'schema_version'")
        conn.commit()
        with self.assertRaises(el.LedgerInconsistentError):
            el.EpisodeLedger(conn, initialize=True)
        with self.assertRaises(el.LedgerInconsistentError):
            el.read_diagnostics(conn)

    def test_autocommit_isolation_level_none_works_identically(self) -> None:
        conn = self.open_conn(isolation_level=None)
        _, ledger = self.make_ledger(conn)
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger, now_ts=t0)
        dec = eval_snapshot(make_snapshot(), now_ts=t0)

        res = ledger.reserve(lease, dec, now_ts=t0)
        self.assertTrue(res.reserved)
        self.assertFalse(conn.in_transaction)
        commit = ledger.commit_sending(lease, res.reservation, dec, now_ts=t0 + 1)
        self.assertTrue(commit.committed)
        self.assertFalse(conn.in_transaction)
        out = ledger.record_send_accepted(
            commit.ticket,
            el.SendReceipt(send_nonce=commit.ticket.send_nonce, receipt_id="rcpt-auto"),
            now_ts=t0 + 2,
        )
        self.assertEqual(out.state, "accepted")
        self.assertFalse(conn.in_transaction)


class TestReworkRegressions(LedgerTestCase):
    def _drive_proven_failures(
        self,
        ledger: el.EpisodeLedger,
        snap: cp.CardSnapshot,
        *,
        start_ts: float,
        count: int,
    ) -> tuple[float, el.OutcomeResult, cp.CardDecision]:
        """Drive `count` consecutive proven transient non-send failures and return next eligible ts."""
        now_ts = start_ts
        last_out: el.OutcomeResult | None = None
        last_dec: cp.CardDecision | None = None
        for idx in range(1, count + 1):
            lease = self.acquire_or_fail(ledger, now_ts=now_ts)
            dec = eval_snapshot(snap, now_ts=now_ts)
            self.assertTrue(dec.eligible, f"Expected eligible decision on attempt {idx}, got {dec}")
            res = ledger.reserve(lease, dec, now_ts=now_ts)
            self.assertTrue(res.reserved, f"Expected reservation on attempt {idx}, got {res}")
            commit = ledger.commit_sending(lease, res.reservation, dec, now_ts=now_ts + 1)
            self.assertTrue(commit.committed, f"Expected commit_sending on attempt {idx}, got {commit}")
            out = ledger.record_transient_non_send(
                commit.ticket,
                reason=f"proven_transient_{idx}",
                proven_non_send=True,
                now_ts=now_ts + 2,
            )
            last_out = out
            last_dec = dec
            if out.next_retry_at is not None:
                now_ts = out.next_retry_at
            else:
                now_ts = now_ts + 2
        assert last_out is not None and last_dec is not None
        return now_ts, last_out, last_dec

    # Case 1a: lost episodes table with intact schema_version must fail closed on default reopen.
    def test_reopen_fails_closed_when_episodes_table_lost_with_schema_version_intact(self) -> None:
        conn1, ledger1 = self.make_ledger()
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease1 = self.acquire_or_fail(ledger1, now_ts=t0)
        snap = make_snapshot(
            task=make_task(id="t_1101a001", current_run_id=1101),
            runs=(make_run(id=1101, task_id="t_1101a001"),),
        )
        dec0 = eval_snapshot(snap, now_ts=t0)
        self.assertTrue(dec0.eligible)

        res = ledger1.reserve(lease1, dec0, now_ts=t0)
        self.assertTrue(res.reserved)
        commit = ledger1.commit_sending(lease1, res.reservation, dec0, now_ts=t0 + 1)
        self.assertTrue(commit.committed)
        out = ledger1.record_send_accepted(
            commit.ticket,
            el.SendReceipt(send_nonce=commit.ticket.send_nonce, receipt_id="rcpt-c1a"),
            now_ts=t0 + 2,
        )
        self.assertEqual(out.state, "accepted")
        conn1.close()

        # Lose only the episodes table while leaving schema_version and control intact on disk.
        fault_conn = self.open_conn()
        self.assertEqual(
            fault_conn.execute("SELECT value FROM ledger_meta WHERE key = 'schema_version'").fetchone(),
            (str(el.SCHEMA_VERSION),),
        )
        fault_conn.execute("DROP TABLE episodes")
        fault_conn.commit()
        self.assertIsNone(
            fault_conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'episodes'"
            ).fetchone()
        )
        fault_conn.close()

        # Default reopen (initialize=True) must fail closed without recreating empty history.
        reopen_conn = self.open_conn()
        with self.assertRaises(el.LedgerInconsistentError):
            el.EpisodeLedger(reopen_conn)
        self.assertFalse(reopen_conn.in_transaction)
        self.assertIsNone(
            reopen_conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'episodes'"
            ).fetchone()
        )
        self.assertEqual(
            reopen_conn.execute("SELECT value FROM ledger_meta WHERE key = 'schema_version'").fetchone(),
            (str(el.SCHEMA_VERSION),),
        )

        # Follow-up operations without re-init must also fail closed with no reseeding or ticket.
        with self.assertRaises(el.LedgerInconsistentError):
            el.read_diagnostics(reopen_conn)
        no_init = el.EpisodeLedger(reopen_conn, initialize=False)
        with self.assertRaises(el.LedgerInconsistentError):
            no_init.reserve(lease1, eval_snapshot(snap, now_ts=t0 + 20), now_ts=t0 + 20)
        with self.assertRaises(el.LedgerInconsistentError):
            no_init.acquire_scanner(DEFAULT_SHARD, "scanner-reopen", now_ts=t0 + 20)
        self.assertIsNone(
            reopen_conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'episodes'"
            ).fetchone()
        )

    # Case 1b: lost disabled control singleton must fail closed on default reopen without enabling.
    def test_reopen_fails_closed_when_disabled_control_singleton_lost(self) -> None:
        conn1, ledger1 = self.make_ledger()
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease1 = self.acquire_or_fail(ledger1, now_ts=t0)
        snap = make_snapshot(
            task=make_task(id="t_1102a002", current_run_id=1102),
            runs=(make_run(id=1102, task_id="t_1102a002"),),
        )
        dec0 = eval_snapshot(snap, now_ts=t0)
        self.assertTrue(dec0.eligible)

        res = ledger1.reserve(lease1, dec0, now_ts=t0)
        self.assertTrue(res.reserved)
        commit = ledger1.commit_sending(lease1, res.reservation, dec0, now_ts=t0 + 1)
        self.assertTrue(commit.committed)
        disabled_out = ledger1.record_missing_auth_or_config(
            commit.ticket,
            reason="missing_secret_c1b",
            now_ts=t0 + 2,
            proven_non_send=True,
        )
        self.assertIsNotNone(disabled_out)
        self.assertEqual(disabled_out.state, "deferred_disabled")
        self.assertTrue(ledger1.diagnostics().disabled)
        conn1.close()

        # Lose only the disabled control singleton row while leaving schema and episodes intact.
        fault_conn = self.open_conn()
        self.assertEqual(
            fault_conn.execute("SELECT disabled FROM ledger_control WHERE singleton_id = 1").fetchone(),
            (1,),
        )
        fault_conn.execute("DELETE FROM ledger_control")
        fault_conn.commit()
        self.assertEqual(fault_conn.execute("SELECT COUNT(*) FROM ledger_control").fetchone(), (0,))
        fault_conn.close()

        # Default reopen (initialize=True) must fail closed without reseeding an enabled singleton.
        reopen_conn = self.open_conn()
        with self.assertRaises(el.LedgerInconsistentError):
            el.EpisodeLedger(reopen_conn)
        self.assertFalse(reopen_conn.in_transaction)
        self.assertEqual(reopen_conn.execute("SELECT COUNT(*) FROM ledger_control").fetchone(), (0,))

        # Diagnostics and follow-up calls must fail closed without enabling or issuing a ticket.
        with self.assertRaises(el.LedgerInconsistentError):
            el.read_diagnostics(reopen_conn)
        no_init = el.EpisodeLedger(reopen_conn, initialize=False)
        with self.assertRaises(el.LedgerInconsistentError):
            no_init.reserve(lease1, eval_snapshot(snap, now_ts=t0 + 20), now_ts=t0 + 20)
        with self.assertRaises(el.LedgerInconsistentError):
            no_init.repair_config(operator="ops", note="cannot repair missing row", now_ts=t0 + 20)
        self.assertEqual(reopen_conn.execute("SELECT COUNT(*) FROM ledger_control").fetchone(), (0,))

    # Case 1 positives: pristine bootstrap, intact reopen, and explicit config repair succeed.
    def test_pristine_bootstrap_intact_reopen_and_explicit_config_repair_positives(self) -> None:
        conn1 = self.open_conn()
        # Simulate an unrelated host table already present before pristine ledger bootstrap.
        conn1.execute("CREATE TABLE host_unrelated (id INTEGER PRIMARY KEY)")
        conn1.commit()
        ledger1 = el.EpisodeLedger(conn1)
        self.assertFalse(conn1.in_transaction)
        self.assertFalse(ledger1.diagnostics().disabled)

        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease1 = self.acquire_or_fail(ledger1, scanner_id="scanner-before", now_ts=t0)
        snap1 = make_snapshot(
            task=make_task(id="t_1103a003", current_run_id=1103),
            runs=(make_run(id=1103, task_id="t_1103a003"),),
        )
        snap2 = make_snapshot(
            task=make_task(id="t_1104a004", current_run_id=1104),
            runs=(make_run(id=1104, task_id="t_1104a004"),),
        )
        dec1 = eval_snapshot(snap1, now_ts=t0)
        self.assertTrue(dec1.eligible)

        res1 = ledger1.reserve(lease1, dec1, now_ts=t0)
        self.assertTrue(res1.reserved)
        com1 = ledger1.commit_sending(lease1, res1.reservation, dec1, now_ts=t0 + 1)
        self.assertTrue(com1.committed)
        acc1 = ledger1.record_send_accepted(
            com1.ticket,
            el.SendReceipt(send_nonce=com1.ticket.send_nonce, receipt_id="rcpt-pos-1"),
            now_ts=t0 + 2,
        )
        self.assertEqual(acc1.state, "accepted")

        ledger1.record_missing_auth_or_config(None, reason="ops_missing_token", now_ts=t0 + 5)
        self.assertTrue(ledger1.quiesce_scanner(lease1, now_ts=t0 + 6))
        self.assertTrue(ledger1.reconcile_shard(DEFAULT_SHARD, now_ts=t0 + 7).quiesced)
        conn1.close()

        # Intact reopen preserves accepted history and disabled state without mutating either.
        conn2, ledger2 = self.make_ledger()
        self.assertFalse(conn2.in_transaction)
        diag2 = ledger2.diagnostics()
        self.assertTrue(diag2.disabled)
        self.assertEqual(diag2.disabled_reason, "ops_missing_token")
        rec1 = ledger2.inspect_episode(dec1.episode.key)
        self.assertIsNotNone(rec1)
        self.assertEqual(rec1.state, "accepted")

        t1 = t0 + 20
        lease2 = self.acquire_or_fail(ledger2, scanner_id="scanner-after", now_ts=t1)
        dec2 = eval_snapshot(snap2, now_ts=t1)
        self.assertTrue(dec2.eligible)
        blocked2 = ledger2.reserve(lease2, dec2, now_ts=t1)
        self.assertFalse(blocked2.reserved)
        self.assertEqual(blocked2.status, "disabled_missing_config")

        # Explicit config repair re-enables ledger while preserving accepted dedup history.
        self.assertTrue(
            ledger2.repair_config(operator="ops", note="restored token", now_ts=t1 + 5)
        )
        self.assertFalse(ledger2.diagnostics().disabled)
        dup1 = ledger2.reserve(lease2, eval_snapshot(snap1, now_ts=t1 + 6), now_ts=t1 + 6)
        self.assertFalse(dup1.reserved)
        self.assertEqual(dup1.status, "already_accepted")

        res2 = ledger2.reserve(lease2, eval_snapshot(snap2, now_ts=t1 + 6), now_ts=t1 + 6)
        self.assertTrue(res2.reserved)
        com2 = ledger2.commit_sending(lease2, res2.reservation, eval_snapshot(snap2, now_ts=t1 + 7), now_ts=t1 + 7)
        self.assertTrue(com2.committed)
        self.assertIsNotNone(com2.ticket)

    # Case 2a: corrupting only stored accepted episode_key must block re-reservation for due decision.
    def test_corrupted_accepted_episode_key_blocks_new_reservation_and_sending(self) -> None:
        conn, ledger = self.make_ledger()
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger, now_ts=t0)
        snap = make_snapshot(
            task=make_task(id="t_2201a001", current_run_id=2201),
            runs=(make_run(id=2201, task_id="t_2201a001"),),
        )
        dec = eval_snapshot(snap, now_ts=t0)
        self.assertTrue(dec.eligible)

        res = ledger.reserve(lease, dec, now_ts=t0)
        self.assertTrue(res.reserved)
        commit = ledger.commit_sending(lease, res.reservation, dec, now_ts=t0 + 1)
        self.assertTrue(commit.committed)
        out = ledger.record_send_accepted(
            commit.ticket,
            el.SendReceipt(send_nonce=commit.ticket.send_nonce, receipt_id="rcpt-c2a"),
            now_ts=t0 + 2,
        )
        self.assertEqual(out.state, "accepted")

        # Corrupt only episode_key, leaving all 7 canonical identity columns untouched.
        conn.execute(
            "UPDATE episodes SET episode_key = ? WHERE episode_key = ?",
            ("corrupted-accepted-key", dec.episode.key),
        )
        conn.commit()
        self.assertEqual(conn.execute("SELECT COUNT(*) FROM episodes").fetchone(), (1,))

        # Original due decision must fail closed rather than creating a fresh reservation.
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.reserve(lease, eval_snapshot(snap, now_ts=t0 + 10), now_ts=t0 + 10)
        self.assertEqual(conn.execute("SELECT COUNT(*) FROM episodes").fetchone(), (1,))
        self.assertEqual(
            conn.execute("SELECT COUNT(*) FROM episodes WHERE state IN ('pending', 'sending')").fetchone(),
            (0,),
        )
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.inspect_episode(dec.episode.key)
        with self.assertRaises(el.LedgerInconsistentError):
            el.read_diagnostics(conn)

    # Case 2b: corrupting pending row's episode_key between reserve and commit fails closed.
    def test_corrupted_pending_episode_key_between_reserve_and_commit_fails_closed(self) -> None:
        conn, ledger = self.make_ledger()
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger, now_ts=t0)
        snap = make_snapshot(
            task=make_task(id="t_2202a002", current_run_id=2202),
            runs=(make_run(id=2202, task_id="t_2202a002"),),
        )
        dec = eval_snapshot(snap, now_ts=t0)
        self.assertTrue(dec.eligible)

        # Positive pending setup succeeds cleanly.
        res = ledger.reserve(lease, dec, now_ts=t0)
        self.assertTrue(res.reserved)
        self.assertIsNotNone(res.reservation)

        # Corrupt only the pending row's episode_key between reserve and commit_sending.
        conn.execute(
            "UPDATE episodes SET episode_key = ? WHERE episode_key = ?",
            ("corrupted-pending-key", dec.episode.key),
        )
        conn.commit()

        # commit_sending must fail closed with LedgerInconsistentError (not soft reservation_mismatch).
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.commit_sending(lease, res.reservation, eval_snapshot(snap, now_ts=t0 + 2), now_ts=t0 + 2)
        self.assertEqual(
            conn.execute("SELECT COUNT(*) FROM episodes WHERE state = 'sending'").fetchone(),
            (0,),
        )

    # Case 2c: corrupting an accepted episode_key between another episode's reserve and commit blocks sending.
    def test_corrupted_accepted_key_between_other_reserve_and_commit_blocks_sending(self) -> None:
        conn, ledger = self.make_ledger()
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger, now_ts=t0)
        snap1 = make_snapshot(
            task=make_task(id="t_2203a003", current_run_id=2203),
            runs=(make_run(id=2203, task_id="t_2203a003"),),
        )
        snap2 = make_snapshot(
            task=make_task(id="t_2204a004", current_run_id=2204),
            runs=(make_run(id=2204, task_id="t_2204a004"),),
        )
        dec1 = eval_snapshot(snap1, now_ts=t0)
        dec2 = eval_snapshot(snap2, now_ts=t0 + 5)
        self.assertTrue(dec1.eligible)
        self.assertTrue(dec2.eligible)

        # Accept episode 1, then reserve episode 2 as separate pending positive setup.
        res1 = ledger.reserve(lease, dec1, now_ts=t0)
        self.assertTrue(res1.reserved)
        com1 = ledger.commit_sending(lease, res1.reservation, dec1, now_ts=t0 + 1)
        self.assertTrue(com1.committed)
        out1 = ledger.record_send_accepted(
            com1.ticket,
            el.SendReceipt(send_nonce=com1.ticket.send_nonce, receipt_id="rcpt-c2c"),
            now_ts=t0 + 2,
        )
        self.assertEqual(out1.state, "accepted")

        res2 = ledger.reserve(lease, dec2, now_ts=t0 + 5)
        self.assertTrue(res2.reserved)
        self.assertIsNotNone(res2.reservation)

        # Corrupt only episode 1's stored accepted episode_key before episode 2 commits sending.
        conn.execute(
            "UPDATE episodes SET episode_key = ? WHERE episode_key = ?",
            ("corrupted-accepted-sibling-key", dec1.episode.key),
        )
        conn.commit()

        # No sending authorization may be granted on inconsistent storage.
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.commit_sending(lease, res2.reservation, eval_snapshot(snap2, now_ts=t0 + 6), now_ts=t0 + 6)
        self.assertEqual(
            conn.execute(
                "SELECT state, send_nonce FROM episodes WHERE episode_key = ?",
                (dec2.episode.key,),
            ).fetchone(),
            ("pending", None),
        )

    # Case 3: missing config with unproven non-send sets disabled+unknown and surfaces after 2 stalled scans.
    def test_missing_config_unproven_non_send_surfaces_unresolved_after_two_stalled_scans_while_disabled(self) -> None:
        _, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger, now_ts=t0)
        snap = make_snapshot(
            task=make_task(id="t_3301a001", current_run_id=3301),
            runs=(make_run(id=3301, task_id="t_3301a001"),),
        )
        other_snap = make_snapshot(
            task=make_task(id="t_3302a002", current_run_id=3302),
            runs=(make_run(id=3302, task_id="t_3302a002"),),
        )
        dec0 = eval_snapshot(snap, now_ts=t0)
        self.assertTrue(dec0.eligible)

        res0 = ledger.reserve(lease, dec0, now_ts=t0)
        self.assertTrue(res0.reserved)
        com0 = ledger.commit_sending(lease, res0.reservation, dec0, now_ts=t0 + 5)
        self.assertTrue(com0.committed)
        out0 = ledger.record_missing_auth_or_config(
            com0.ticket,
            reason="missing_auth_mid_send",
            now_ts=t0 + 30,
            proven_non_send=False,
        )
        self.assertIsNotNone(out0)
        self.assertEqual(out0.state, "unknown")

        ro_conn = self.open_conn(read_only=True, journal_mode=None)
        diag0 = el.read_diagnostics(ro_conn)
        self.assertTrue(diag0.disabled)
        self.assertEqual(diag0.disabled_reason, "missing_auth_mid_send")
        self.assertEqual(len(diag0.all_unresolved), 1)
        self.assertEqual(diag0.all_unresolved[0].episode_key, dec0.episode.key)
        self.assertEqual(diag0.all_unresolved[0].state, "unknown")
        self.assertEqual(diag0.all_unresolved[0].stalled_scans_since_unresolved, 0)
        self.assertFalse(diag0.all_unresolved[0].surfaced)
        self.assertEqual(diag0.surfaced_unresolved, ())

        # Repeated poll within Scan 0 interval cannot increment count, stays disabled, no reservation.
        rep0 = ledger.reserve(lease, eval_snapshot(snap, now_ts=t0 + 100), now_ts=t0 + 100)
        self.assertFalse(rep0.reserved)
        self.assertIsNone(rep0.reservation)
        diag0_rep = el.read_diagnostics(ro_conn)
        self.assertTrue(diag0_rep.disabled)
        self.assertEqual(diag0_rep.all_unresolved[0].stalled_scans_since_unresolved, 0)
        self.assertEqual(diag0_rep.surfaced_unresolved, ())

        # Further eligible stalled scan #1 (+600s): count reaches 1, still not surfaced, still disabled.
        t1 = t0 + SCAN_INTERVAL
        lease = self.acquire_or_fail(ledger, now_ts=t1)
        scan1 = ledger.reserve(lease, eval_snapshot(snap, now_ts=t1), now_ts=t1)
        self.assertFalse(scan1.reserved)
        self.assertIsNone(scan1.reservation)
        diag1 = el.read_diagnostics(ro_conn)
        self.assertTrue(diag1.disabled)
        self.assertEqual(diag1.all_unresolved[0].stalled_scans_since_unresolved, 1)
        self.assertFalse(diag1.all_unresolved[0].surfaced)
        self.assertEqual(diag1.surfaced_unresolved, ())

        # Repeated poll within Scan 1 interval cannot increment beyond 1.
        rep1 = ledger.reserve(lease, eval_snapshot(snap, now_ts=t1 + 120), now_ts=t1 + 120)
        self.assertFalse(rep1.reserved)
        self.assertIsNone(rep1.reservation)
        diag1_rep = el.read_diagnostics(ro_conn)
        self.assertTrue(diag1_rep.disabled)
        self.assertEqual(diag1_rep.all_unresolved[0].stalled_scans_since_unresolved, 1)
        self.assertEqual(diag1_rep.surfaced_unresolved, ())

        # Further eligible stalled scan #2 (+1200s): count reaches 2, surfaced via read-only diagnostics.
        t2 = t0 + 2 * SCAN_INTERVAL
        lease = self.acquire_or_fail(ledger, now_ts=t2)
        scan2 = ledger.reserve(lease, eval_snapshot(snap, now_ts=t2), now_ts=t2)
        self.assertFalse(scan2.reserved)
        self.assertIsNone(scan2.reservation)
        diag2 = el.read_diagnostics(ro_conn)
        self.assertTrue(diag2.disabled)
        self.assertEqual(len(diag2.surfaced_unresolved), 1)
        surfaced = diag2.surfaced_unresolved[0]
        self.assertEqual(surfaced.episode_key, dec0.episode.key)
        self.assertEqual(surfaced.state, "unknown")
        self.assertEqual(surfaced.stalled_scans_since_unresolved, 2)
        self.assertTrue(surfaced.surfaced)

        # Repeated poll within Scan 2 interval stays at 2, and another due card still cannot reserve.
        rep2 = ledger.reserve(lease, eval_snapshot(snap, now_ts=t2 + 120), now_ts=t2 + 120)
        self.assertFalse(rep2.reserved)
        diag2_rep = el.read_diagnostics(ro_conn)
        self.assertTrue(diag2_rep.disabled)
        self.assertEqual(diag2_rep.surfaced_unresolved[0].stalled_scans_since_unresolved, 2)

        other_dec = eval_snapshot(other_snap, now_ts=t2 + 130)
        self.assertTrue(other_dec.eligible)
        other_res = ledger.reserve(lease, other_dec, now_ts=t2 + 130)
        self.assertFalse(other_res.reserved)
        self.assertEqual(other_res.status, "disabled_missing_config")
        self.assertIsNone(ledger.inspect_episode(other_dec.episode.key))

    # Case 4a: allow_retry after prior proven failures preserves spent retry budget across restart.
    def test_manual_allow_retry_preserves_spent_retry_budget_after_prior_proven_failures(self) -> None:
        conn1, ledger1 = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        snap = make_snapshot(
            task=make_task(id="t_4401a001", current_run_id=4401),
            runs=(make_run(id=4401, task_id="t_4401a001"),),
        )
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        # Spend 2 prior proven failures (1-interval and 2-interval backoffs).
        next_ts, out2, dec = self._drive_proven_failures(ledger1, snap, start_ts=t0, count=2)
        self.assertEqual(out2.state, "retry_wait")
        self.assertEqual(out2.retry_count, 2)
        self.assertEqual(out2.backoff_intervals, 2)

        # Attempt 3 enters sending then turns ambiguous (unknown) with retry_count still 2.
        lease1 = self.acquire_or_fail(ledger1, now_ts=next_ts)
        res3 = ledger1.reserve(lease1, eval_snapshot(snap, now_ts=next_ts), now_ts=next_ts)
        self.assertTrue(res3.reserved)
        self.assertEqual(res3.reservation.retry_count, 2)
        com3 = ledger1.commit_sending(lease1, res3.reservation, eval_snapshot(snap, now_ts=next_ts + 1), now_ts=next_ts + 1)
        self.assertTrue(com3.committed)
        unk = ledger1.record_send_unknown(com3.ticket, reason="timeout_after_2_retries", now_ts=next_ts + 5)
        self.assertEqual(unk.state, "unknown")
        self.assertEqual(unk.retry_count, 2)

        # Operator proves non-delivery via allow_retry; spent retry_count=2 must be preserved.
        reconciled = ledger1.reconcile_episode_manually(
            dec.episode.key,
            resolution="allow_retry",
            operator="rebecca",
            note="gateway confirmed non-delivery",
            now_ts=next_ts + 10,
        )
        self.assertTrue(reconciled.reconciled)
        self.assertEqual(reconciled.previous_state, "unknown")
        self.assertEqual(reconciled.new_state, "retry_wait")
        persisted = ledger1.inspect_episode(dec.episode.key)
        self.assertIsNotNone(persisted)
        self.assertEqual(persisted.state, "retry_wait")
        self.assertEqual(persisted.retry_count, 2)

        # Persist across restart and confirm remaining budget is strictly 4-interval delay then latch.
        self.assertTrue(ledger1.quiesce_scanner(lease1, now_ts=next_ts + 11))
        self.assertTrue(ledger1.reconcile_shard(DEFAULT_SHARD, now_ts=next_ts + 12).quiesced)
        conn1.close()

        _, ledger2 = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        t_resume = next_ts + 15
        lease2 = self.acquire_or_fail(ledger2, scanner_id="scanner-restarted", now_ts=t_resume)
        res_retry = ledger2.reserve(lease2, eval_snapshot(snap, now_ts=t_resume), now_ts=t_resume)
        self.assertTrue(res_retry.reserved)
        self.assertEqual(res_retry.reservation.retry_count, 2)
        com_retry = ledger2.commit_sending(
            lease2,
            res_retry.reservation,
            eval_snapshot(snap, now_ts=t_resume + 1),
            now_ts=t_resume + 1,
        )
        self.assertTrue(com_retry.committed)
        out3 = ledger2.record_transient_non_send(
            com_retry.ticket,
            reason="proven_transient_3",
            proven_non_send=True,
            now_ts=t_resume + 2,
        )
        self.assertEqual(out3.state, "retry_wait")
        self.assertEqual(out3.retry_count, 3)
        self.assertEqual(out3.backoff_intervals, 4)

        # Blocked before 4-interval backoff elapses.
        early_ts = out3.next_retry_at - 1
        lease2 = self.acquire_or_fail(ledger2, scanner_id="scanner-restarted", now_ts=early_ts)
        early = ledger2.reserve(lease2, eval_snapshot(snap, now_ts=early_ts), now_ts=early_ts)
        self.assertFalse(early.reserved)
        self.assertEqual(early.status, "retry_backoff_active")

        # 4th proven failure latches permanently with no extra automatic attempts.
        t_final = out3.next_retry_at
        lease2 = self.acquire_or_fail(ledger2, scanner_id="scanner-restarted", now_ts=t_final)
        res_final = ledger2.reserve(lease2, eval_snapshot(snap, now_ts=t_final), now_ts=t_final)
        self.assertTrue(res_final.reserved)
        self.assertEqual(res_final.reservation.retry_count, 3)
        com_final = ledger2.commit_sending(
            lease2,
            res_final.reservation,
            eval_snapshot(snap, now_ts=t_final + 1),
            now_ts=t_final + 1,
        )
        self.assertTrue(com_final.committed)
        out4 = ledger2.record_transient_non_send(
            com_final.ticket,
            reason="proven_transient_4",
            proven_non_send=True,
            now_ts=t_final + 2,
        )
        self.assertEqual(out4.state, "latched")
        self.assertEqual(out4.retry_count, 4)

    # Case 4b: allow_retry after 3 prior proven failures latches immediately on next proven failure.
    def test_manual_allow_retry_after_three_prior_failures_latches_without_extra_attempts(self) -> None:
        _, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        snap = make_snapshot(
            task=make_task(id="t_4402a002", current_run_id=4402),
            runs=(make_run(id=4402, task_id="t_4402a002"),),
        )
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        # Spend all 3 backoff delays (1, 2, 4 -> retry_count=3).
        next_ts, out3, dec = self._drive_proven_failures(ledger, snap, start_ts=t0, count=3)
        self.assertEqual(out3.state, "retry_wait")
        self.assertEqual(out3.retry_count, 3)
        self.assertEqual(out3.backoff_intervals, 4)

        # Final attempt enters sending then goes unknown with retry_count=3.
        lease = self.acquire_or_fail(ledger, now_ts=next_ts)
        res4 = ledger.reserve(lease, eval_snapshot(snap, now_ts=next_ts), now_ts=next_ts)
        self.assertTrue(res4.reserved)
        self.assertEqual(res4.reservation.retry_count, 3)
        com4 = ledger.commit_sending(lease, res4.reservation, eval_snapshot(snap, now_ts=next_ts + 1), now_ts=next_ts + 1)
        self.assertTrue(com4.committed)
        unk = ledger.record_send_unknown(com4.ticket, reason="timeout_on_final_attempt", now_ts=next_ts + 5)
        self.assertEqual(unk.state, "unknown")
        self.assertEqual(unk.retry_count, 3)

        reconciled = ledger.reconcile_episode_manually(
            dec.episode.key,
            resolution="allow_retry",
            operator="rebecca",
            note="proved non-delivery on final attempt",
            now_ts=next_ts + 10,
        )
        self.assertTrue(reconciled.reconciled)
        self.assertEqual(reconciled.new_state, "retry_wait")
        persisted = ledger.inspect_episode(dec.episode.key)
        self.assertIsNotNone(persisted)
        self.assertEqual(persisted.retry_count, 3)

        # Re-executing that single final attempt and failing must latch immediately (no new 1/2/4 cycle).
        res_retry = ledger.reserve(lease, eval_snapshot(snap, now_ts=next_ts + 12), now_ts=next_ts + 12)
        self.assertTrue(res_retry.reserved)
        self.assertEqual(res_retry.reservation.retry_count, 3)
        com_retry = ledger.commit_sending(
            lease,
            res_retry.reservation,
            eval_snapshot(snap, now_ts=next_ts + 13),
            now_ts=next_ts + 13,
        )
        self.assertTrue(com_retry.committed)
        latched = ledger.record_transient_non_send(
            com_retry.ticket,
            reason="final_proven_failure",
            proven_non_send=True,
            now_ts=next_ts + 14,
        )
        self.assertEqual(latched.state, "latched")
        self.assertEqual(latched.retry_count, 4)

    # Case 4c: allow_retry must refuse to clear an exhausted latch.
    def test_manual_allow_retry_refuses_to_clear_exhausted_latch(self) -> None:
        conn1, ledger1 = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        snap = make_snapshot(
            task=make_task(id="t_4403a003", current_run_id=4403),
            runs=(make_run(id=4403, task_id="t_4403a003"),),
        )
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        lat_ts, out4, dec = self._drive_proven_failures(ledger1, snap, start_ts=t0, count=4)
        self.assertEqual(out4.state, "latched")
        self.assertEqual(out4.retry_count, 4)

        # allow_retry on an exhausted latch must be refused without clearing or mutating the latch.
        refused = ledger1.reconcile_episode_manually(
            dec.episode.key,
            resolution="allow_retry",
            operator="rebecca",
            note="must not clear exhausted latch",
            now_ts=lat_ts + 10,
        )
        self.assertFalse(refused.reconciled)
        self.assertEqual(refused.previous_state, "latched")
        self.assertEqual(refused.new_state, "latched")

        lease1 = self.acquire_or_fail(ledger1, now_ts=lat_ts + 11)
        self.assertTrue(ledger1.quiesce_scanner(lease1, now_ts=lat_ts + 12))
        self.assertTrue(ledger1.reconcile_shard(DEFAULT_SHARD, now_ts=lat_ts + 13).quiesced)
        conn1.close()

        # Reopen from disk: latch persists and still blocks any automatic attempts.
        _, ledger2 = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        persisted = ledger2.inspect_episode(dec.episode.key)
        self.assertIsNotNone(persisted)
        self.assertEqual(persisted.state, "latched")
        self.assertEqual(persisted.retry_count, 4)

        t_after = lat_ts + SCAN_INTERVAL
        lease2 = self.acquire_or_fail(ledger2, scanner_id="scanner-after", now_ts=t_after)
        blocked = ledger2.reserve(lease2, eval_snapshot(snap, now_ts=t_after), now_ts=t_after)
        self.assertFalse(blocked.reserved)
        self.assertEqual(blocked.status, "unresolved_latched")

    # Case 4 positives: fresh unknown allow_retry and latched accepted/suppressed outcomes remain valid.
    def test_manual_reconciliation_retains_fresh_allow_retry_and_latched_accepted_suppressed_outcomes(self) -> None:
        _, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        snap_acc = make_snapshot(
            task=make_task(id="t_4404a004", current_run_id=4404),
            runs=(make_run(id=4404, task_id="t_4404a004"),),
        )
        snap_sup = make_snapshot(
            task=make_task(id="t_4405a005", current_run_id=4405),
            runs=(make_run(id=4405, task_id="t_4405a005"),),
        )
        snap_fresh = make_snapshot(
            task=make_task(id="t_4406a006", current_run_id=4406),
            runs=(make_run(id=4406, task_id="t_4406a006"),),
        )

        # Drive two cards to exhausted latch first, then create a fresh unknown card.
        t_after_acc, out_acc, dec_acc = self._drive_proven_failures(ledger, snap_acc, start_ts=t0, count=4)
        self.assertEqual(out_acc.state, "latched")
        t_after_sup, out_sup, dec_sup = self._drive_proven_failures(
            ledger, snap_sup, start_ts=t_after_acc + 10, count=4
        )
        self.assertEqual(out_sup.state, "latched")

        t_fresh = t_after_sup + 10
        lease = self.acquire_or_fail(ledger, now_ts=t_fresh)
        dec_fresh = eval_snapshot(snap_fresh, now_ts=t_fresh)
        self.assertTrue(dec_fresh.eligible)
        res_f = ledger.reserve(lease, dec_fresh, now_ts=t_fresh)
        self.assertTrue(res_f.reserved)
        com_f = ledger.commit_sending(lease, res_f.reservation, dec_fresh, now_ts=t_fresh + 1)
        self.assertTrue(com_f.committed)
        unk_f = ledger.record_send_unknown(com_f.ticket, reason="fresh_timeout", now_ts=t_fresh + 2)
        self.assertEqual(unk_f.state, "unknown")
        self.assertEqual(unk_f.retry_count, 0)

        # 1. Fresh ambiguity allow_retry still removes row and permits clean reservation with retry_count=0.
        r_fresh = ledger.reconcile_episode_manually(
            dec_fresh.episode.key,
            resolution="allow_retry",
            operator="rebecca",
            note="confirmed non-delivery on fresh attempt",
            now_ts=t_fresh + 5,
        )
        self.assertTrue(r_fresh.reconciled)
        self.assertEqual(r_fresh.previous_state, "unknown")
        self.assertIsNone(r_fresh.new_state)
        self.assertIsNone(ledger.inspect_episode(dec_fresh.episode.key))

        res_f2 = ledger.reserve(lease, eval_snapshot(snap_fresh, now_ts=t_fresh + 6), now_ts=t_fresh + 6)
        self.assertTrue(res_f2.reserved)
        self.assertEqual(res_f2.reservation.retry_count, 0)
        com_f2 = ledger.commit_sending(
            lease, res_f2.reservation, eval_snapshot(snap_fresh, now_ts=t_fresh + 7), now_ts=t_fresh + 7
        )
        self.assertTrue(com_f2.committed)
        acc_f2 = ledger.record_send_accepted(
            com_f2.ticket,
            el.SendReceipt(send_nonce=com_f2.ticket.send_nonce, receipt_id="rcpt-fresh-ok"),
            now_ts=t_fresh + 8,
        )
        self.assertEqual(acc_f2.state, "accepted")

        # 2. Latched episode can still be manually reconciled as accepted.
        r_acc = ledger.reconcile_episode_manually(
            dec_acc.episode.key,
            resolution="accepted",
            operator="rebecca",
            note="delivered out of band",
            receipt_id="manual-latched-ok",
            now_ts=t_fresh + 10,
        )
        self.assertTrue(r_acc.reconciled)
        self.assertEqual(r_acc.previous_state, "latched")
        self.assertEqual(r_acc.new_state, "accepted")
        dup_acc = ledger.reserve(lease, eval_snapshot(snap_acc, now_ts=t_fresh + 11), now_ts=t_fresh + 11)
        self.assertFalse(dup_acc.reserved)
        self.assertEqual(dup_acc.status, "already_accepted")

        # 3. Latched episode can still be manually reconciled as suppressed.
        r_sup = ledger.reconcile_episode_manually(
            dec_sup.episode.key,
            resolution="suppressed",
            operator="rebecca",
            note="suppressed after outage",
            now_ts=t_fresh + 12,
        )
        self.assertTrue(r_sup.reconciled)
        self.assertEqual(r_sup.previous_state, "latched")
        self.assertEqual(r_sup.new_state, "reconciled_suppressed")
        dup_sup = ledger.reserve(lease, eval_snapshot(snap_sup, now_ts=t_fresh + 13), now_ts=t_fresh + 13)
        self.assertFalse(dup_sup.reserved)
        self.assertEqual(dup_sup.status, "already_reconciled")

    # Case 5a: downgrading stored retry_count from 3 to 1 in retry_wait before due reserve must fail closed.
    def test_corrupted_retry_wait_downgraded_retry_count_before_reserve_fails_closed(self) -> None:
        conn, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        snap = make_snapshot(
            task=make_task(id="t_5501a001", current_run_id=5501),
            runs=(make_run(id=5501, task_id="t_5501a001"),),
        )
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        # Reach three proven failures via API with valid (retry_count, backoff_intervals) = (3, 4).
        due_ts, out3, dec = self._drive_proven_failures(ledger, snap, start_ts=t0, count=3)
        ep_key = dec.episode.key
        self.assertEqual(out3.state, "retry_wait")
        self.assertEqual(out3.retry_count, 3)
        self.assertEqual(out3.backoff_intervals, 4)
        self.assertEqual(out3.next_retry_at, due_ts)

        # Acquire a valid scanner lease at due_ts while ledger state is still valid so reserve() is directly tested.
        lease = self.acquire_or_fail(ledger, now_ts=due_ts)

        persisted_before = ledger.inspect_episode(ep_key)
        self.assertIsNotNone(persisted_before)
        self.assertEqual(persisted_before.state, "retry_wait")
        self.assertEqual(persisted_before.retry_count, 3)
        self.assertEqual(persisted_before.backoff_intervals, 4)
        self.assertEqual(persisted_before.next_retry_at, due_ts)
        self.assertIsNone(persisted_before.reservation_token)
        self.assertIsNone(persisted_before.send_nonce)
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, reservation_token, send_nonce "
                "FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            ("retry_wait", 3, 4, due_ts, None, None),
        )

        # Inject fault: change only stored retry_count from 3 to 1 while backoff_intervals remains 4.
        conn.execute(
            "UPDATE episodes SET retry_count = 1 WHERE episode_key = ?",
            (ep_key,),
        )
        conn.commit()

        # Due reservation must fail closed rather than granting an extra retry cycle.
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.reserve(lease, eval_snapshot(snap, now_ts=due_ts), now_ts=due_ts)

        # Verify no state advancement occurred and read/diagnostic paths also fail closed.
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, reservation_token, send_nonce "
                "FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            ("retry_wait", 1, 4, due_ts, None, None),
        )
        self.assertEqual(
            conn.execute("SELECT COUNT(*) FROM episodes WHERE state IN ('pending', 'sending')").fetchone(),
            (0,),
        )
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.inspect_episode(ep_key)
        with self.assertRaises(el.LedgerInconsistentError):
            el.read_diagnostics(conn)

    # Case 5b: downgrading stored retry_count from 3 to 1 in pending after due reserve before commit must fail closed.
    def test_corrupted_pending_downgraded_retry_count_before_commit_fails_closed(self) -> None:
        conn, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        snap = make_snapshot(
            task=make_task(id="t_5502a002", current_run_id=5502),
            runs=(make_run(id=5502, task_id="t_5502a002"),),
        )
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        # Reach three proven failures via API with valid (retry_count, backoff_intervals) = (3, 4).
        due_ts, out3, dec = self._drive_proven_failures(ledger, snap, start_ts=t0, count=3)
        ep_key = dec.episode.key
        self.assertEqual(out3.state, "retry_wait")
        self.assertEqual(out3.retry_count, 3)
        self.assertEqual(out3.backoff_intervals, 4)
        self.assertEqual(out3.next_retry_at, due_ts)

        # Perform valid due reservation and verify actual pending representation retains (3, 4, due_ts).
        lease = self.acquire_or_fail(ledger, now_ts=due_ts)
        res = ledger.reserve(lease, eval_snapshot(snap, now_ts=due_ts), now_ts=due_ts)
        self.assertTrue(res.reserved)
        self.assertIsNotNone(res.reservation)
        self.assertEqual(res.reservation.retry_count, 3)

        persisted_before = ledger.inspect_episode(ep_key)
        self.assertIsNotNone(persisted_before)
        self.assertEqual(persisted_before.state, "pending")
        self.assertEqual(persisted_before.retry_count, 3)
        self.assertEqual(persisted_before.backoff_intervals, 4)
        self.assertEqual(persisted_before.next_retry_at, due_ts)
        self.assertEqual(persisted_before.reservation_token, res.reservation.reservation_token)
        self.assertIsNone(persisted_before.send_nonce)
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, reservation_token, send_nonce "
                "FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            ("pending", 3, 4, due_ts, res.reservation.reservation_token, None),
        )

        # Inject fault: change only stored retry_count from 3 to 1 after valid due reservation before commit.
        conn.execute(
            "UPDATE episodes SET retry_count = 1 WHERE episode_key = ?",
            (ep_key,),
        )
        conn.commit()

        # Commit must fail closed because pending retains backoff_intervals=4 which is impossible for retry_count=1.
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.commit_sending(
                lease,
                res.reservation,
                eval_snapshot(snap, now_ts=due_ts + 1),
                now_ts=due_ts + 1,
            )

        # Verify no advancement to sending and expired-lease re-reserve/inspect/diagnostics also fail closed.
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, reservation_token, "
                "send_nonce, sending_committed_at FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            ("pending", 1, 4, due_ts, res.reservation.reservation_token, None, None),
        )
        self.assertEqual(
            conn.execute("SELECT COUNT(*) FROM episodes WHERE state = 'sending'").fetchone(),
            (0,),
        )
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.reserve(
                lease,
                eval_snapshot(snap, now_ts=res.reservation.lease_expires_at),
                now_ts=res.reservation.lease_expires_at,
            )
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.inspect_episode(ep_key)
        with self.assertRaises(el.LedgerInconsistentError):
            el.read_diagnostics(conn)

    # Case 5c: impossible retry_wait row with exhausted retry_count=4 must fail closed without advancing.
    def test_impossible_retry_wait_count_four_fails_closed(self) -> None:
        conn, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        snap = make_snapshot(
            task=make_task(id="t_5503a003", current_run_id=5503),
            runs=(make_run(id=5503, task_id="t_5503a003"),),
        )
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        # Reach valid (retry_count, backoff_intervals) = (3, 4) before injecting impossible count 4.
        due_ts, out3, dec = self._drive_proven_failures(ledger, snap, start_ts=t0, count=3)
        ep_key = dec.episode.key
        self.assertEqual(out3.state, "retry_wait")
        self.assertEqual(out3.retry_count, 3)
        self.assertEqual(out3.backoff_intervals, 4)
        self.assertEqual(out3.next_retry_at, due_ts)

        # Acquire a valid scanner lease before fault injection so due reserve() is exercised directly.
        lease = self.acquire_or_fail(ledger, now_ts=due_ts)
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, reservation_token, send_nonce "
                "FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            ("retry_wait", 3, 4, due_ts, None, None),
        )

        # Inject fault: retry_count=4 is only valid once latched and is impossible in retry_wait.
        conn.execute(
            "UPDATE episodes SET retry_count = 4 WHERE episode_key = ?",
            (ep_key,),
        )
        conn.commit()

        with self.assertRaises(el.LedgerInconsistentError):
            ledger.reserve(lease, eval_snapshot(snap, now_ts=due_ts), now_ts=due_ts)

        # Confirm row did not advance to pending/sending and inspection/diagnostics fail closed.
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, reservation_token, send_nonce "
                "FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            ("retry_wait", 4, 4, due_ts, None, None),
        )
        self.assertEqual(
            conn.execute("SELECT COUNT(*) FROM episodes WHERE state IN ('pending', 'sending')").fetchone(),
            (0,),
        )
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.inspect_episode(ep_key)
        with self.assertRaises(el.LedgerInconsistentError):
            el.read_diagnostics(conn)

    # Case 5 positive: legitimate 1/2/4 retry progression with 600s/900s preserves valid pending/retry_wait states.
    def test_positive_legitimate_1_2_4_retry_progression_and_pending_backoff_representation(self) -> None:
        _, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        snap = make_snapshot(
            task=make_task(id="t_5504a004", current_run_id=5504),
            runs=(make_run(id=5504, task_id="t_5504a004"),),
        )

        # 600s scan is still below 900s inactivity threshold; 900s becomes eligible.
        self.assertFalse(eval_snapshot(snap, now_ts=BASE_TS + SCAN_INTERVAL).eligible)
        now_ts = BASE_TS + INACTIVITY_THRESHOLD

        expected_pairs = ((1, 1), (2, 2), (3, 4))
        prev_retry_count = 0
        prev_backoff = None
        prev_due_ts = None
        ep_key = ""

        for expected_retry_count, expected_backoff in expected_pairs:
            lease = self.acquire_or_fail(ledger, now_ts=now_ts)
            dec = eval_snapshot(snap, now_ts=now_ts)
            self.assertTrue(dec.eligible)
            ep_key = dec.episode.key
            res = ledger.reserve(lease, dec, now_ts=now_ts)
            self.assertTrue(res.reserved)
            self.assertEqual(res.reservation.retry_count, prev_retry_count)

            pending_rec = ledger.inspect_episode(ep_key)
            self.assertIsNotNone(pending_rec)
            self.assertEqual(pending_rec.state, "pending")
            self.assertEqual(pending_rec.retry_count, prev_retry_count)
            self.assertEqual(pending_rec.backoff_intervals, prev_backoff)
            self.assertEqual(pending_rec.next_retry_at, prev_due_ts)

            commit = ledger.commit_sending(
                lease,
                res.reservation,
                eval_snapshot(snap, now_ts=now_ts + 1),
                now_ts=now_ts + 1,
            )
            self.assertTrue(commit.committed)
            fail_ts = now_ts + 2
            out = ledger.record_transient_non_send(
                commit.ticket,
                reason=f"legit_transient_{expected_retry_count}",
                proven_non_send=True,
                now_ts=fail_ts,
            )
            self.assertEqual(out.state, "retry_wait")
            self.assertEqual(out.retry_count, expected_retry_count)
            self.assertEqual(out.backoff_intervals, expected_backoff)
            self.assertEqual(out.next_retry_at, fail_ts + expected_backoff * SCAN_INTERVAL)

            prev_retry_count = expected_retry_count
            prev_backoff = expected_backoff
            prev_due_ts = out.next_retry_at
            now_ts = out.next_retry_at

        # Final 4th attempt observes pending (3, 4, due_ts) and latches permanently on proven failure.
        lease = self.acquire_or_fail(ledger, now_ts=now_ts)
        dec_final = eval_snapshot(snap, now_ts=now_ts)
        res_final = ledger.reserve(lease, dec_final, now_ts=now_ts)
        self.assertTrue(res_final.reserved)
        self.assertEqual(res_final.reservation.retry_count, 3)
        pending_final = ledger.inspect_episode(ep_key)
        self.assertIsNotNone(pending_final)
        self.assertEqual(pending_final.state, "pending")
        self.assertEqual(pending_final.retry_count, 3)
        self.assertEqual(pending_final.backoff_intervals, 4)
        self.assertEqual(pending_final.next_retry_at, prev_due_ts)

        com_final = ledger.commit_sending(
            lease,
            res_final.reservation,
            eval_snapshot(snap, now_ts=now_ts + 1),
            now_ts=now_ts + 1,
        )
        self.assertTrue(com_final.committed)
        latched = ledger.record_transient_non_send(
            com_final.ticket,
            reason="legit_transient_4",
            proven_non_send=True,
            now_ts=now_ts + 2,
        )
        self.assertEqual(latched.state, "latched")
        self.assertEqual(latched.retry_count, 4)
        latched_rec = ledger.inspect_episode(ep_key)
        self.assertIsNotNone(latched_rec)
        self.assertEqual(latched_rec.state, "latched")
        self.assertEqual(latched_rec.retry_count, 4)
        self.assertIsNone(latched_rec.backoff_intervals)
        self.assertIsNone(latched_rec.next_retry_at)

    # Case 5 positive: expired pending discard and direct replacement preserve valid retry/backoff combinations.
    def test_positive_expired_pending_discard_and_replacement_preserve_retry_backoff_consistency(self) -> None:
        _, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL, pre_send_lease_seconds=60)
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        # 1. Expired pending after 3 failures discarded on commit_sending reverts cleanly to retry_wait (3, 4).
        snap_a = make_snapshot(
            task=make_task(id="t_5505a005", current_run_id=5505),
            runs=(make_run(id=5505, task_id="t_5505a005"),),
        )
        due_a, out_a3, dec_a = self._drive_proven_failures(ledger, snap_a, start_ts=t0, count=3)
        self.assertEqual((out_a3.retry_count, out_a3.backoff_intervals), (3, 4))
        lease_a = self.acquire_or_fail(ledger, now_ts=due_a)
        res_a1 = ledger.reserve(lease_a, eval_snapshot(snap_a, now_ts=due_a), now_ts=due_a)
        self.assertTrue(res_a1.reserved)
        discarded = ledger.commit_sending(
            lease_a,
            res_a1.reservation,
            eval_snapshot(snap_a, now_ts=due_a + 60),
            now_ts=due_a + 60,
        )
        self.assertFalse(discarded.committed)
        self.assertEqual(discarded.status, "discarded_stale_lease")

        reverted_a = ledger.inspect_episode(dec_a.episode.key)
        self.assertIsNotNone(reverted_a)
        self.assertEqual(reverted_a.state, "retry_wait")
        self.assertEqual(reverted_a.retry_count, 3)
        self.assertEqual(reverted_a.backoff_intervals, 4)
        self.assertEqual(reverted_a.next_retry_at, due_a)

        res_a2 = ledger.reserve(lease_a, eval_snapshot(snap_a, now_ts=due_a + 61), now_ts=due_a + 61)
        self.assertTrue(res_a2.reserved)
        self.assertEqual(res_a2.reservation.retry_count, 3)
        com_a2 = ledger.commit_sending(
            lease_a,
            res_a2.reservation,
            eval_snapshot(snap_a, now_ts=due_a + 62),
            now_ts=due_a + 62,
        )
        self.assertTrue(com_a2.committed)
        lat_a = ledger.record_transient_non_send(
            com_a2.ticket,
            reason="post_discard_final_failure",
            proven_non_send=True,
            now_ts=due_a + 63,
        )
        self.assertEqual(lat_a.state, "latched")
        self.assertEqual(lat_a.retry_count, 4)

        # 2. Expired pending after 2 failures replaced directly by reserve() preserves (2, 2) through completion.
        snap_b = make_snapshot(
            task=make_task(id="t_5506a006", current_run_id=5506),
            runs=(make_run(id=5506, task_id="t_5506a006"),),
        )
        due_b, out_b2, dec_b = self._drive_proven_failures(ledger, snap_b, start_ts=due_a + 70, count=2)
        self.assertEqual((out_b2.retry_count, out_b2.backoff_intervals), (2, 2))
        lease_b = self.acquire_or_fail(ledger, now_ts=due_b)
        res_b1 = ledger.reserve(lease_b, eval_snapshot(snap_b, now_ts=due_b), now_ts=due_b)
        self.assertTrue(res_b1.reserved)

        res_b2 = ledger.reserve(lease_b, eval_snapshot(snap_b, now_ts=due_b + 60), now_ts=due_b + 60)
        self.assertTrue(res_b2.reserved)
        self.assertEqual(res_b2.reservation.retry_count, 2)
        self.assertNotEqual(res_b2.reservation.reservation_token, res_b1.reservation.reservation_token)
        replaced_b = ledger.inspect_episode(dec_b.episode.key)
        self.assertIsNotNone(replaced_b)
        self.assertEqual(replaced_b.state, "pending")
        self.assertEqual(replaced_b.retry_count, 2)
        self.assertEqual(replaced_b.backoff_intervals, 2)
        self.assertEqual(replaced_b.next_retry_at, due_b)

        com_b2 = ledger.commit_sending(
            lease_b,
            res_b2.reservation,
            eval_snapshot(snap_b, now_ts=due_b + 61),
            now_ts=due_b + 61,
        )
        self.assertTrue(com_b2.committed)
        out_b3 = ledger.record_transient_non_send(
            com_b2.ticket,
            reason="post_replace_transient_3",
            proven_non_send=True,
            now_ts=due_b + 62,
        )
        self.assertEqual(out_b3.state, "retry_wait")
        self.assertEqual(out_b3.retry_count, 3)
        self.assertEqual(out_b3.backoff_intervals, 4)

        # 3. Fresh expired pending (retry_count=0, backoff_intervals=None) replaced cleanly and accepted.
        snap_c = make_snapshot(
            task=make_task(id="t_5507a007", current_run_id=5507),
            runs=(make_run(id=5507, task_id="t_5507a007"),),
        )
        t_c0 = due_b + 70
        lease_c = self.acquire_or_fail(ledger, now_ts=t_c0)
        dec_c = eval_snapshot(snap_c, now_ts=t_c0)
        res_c1 = ledger.reserve(lease_c, dec_c, now_ts=t_c0)
        self.assertTrue(res_c1.reserved)
        res_c2 = ledger.reserve(lease_c, eval_snapshot(snap_c, now_ts=t_c0 + 60), now_ts=t_c0 + 60)
        self.assertTrue(res_c2.reserved)
        self.assertEqual(res_c2.reservation.retry_count, 0)
        replaced_c = ledger.inspect_episode(dec_c.episode.key)
        self.assertIsNotNone(replaced_c)
        self.assertEqual(replaced_c.state, "pending")
        self.assertEqual(replaced_c.retry_count, 0)
        self.assertIsNone(replaced_c.backoff_intervals)
        self.assertIsNone(replaced_c.next_retry_at)
        com_c2 = ledger.commit_sending(
            lease_c,
            res_c2.reservation,
            eval_snapshot(snap_c, now_ts=t_c0 + 61),
            now_ts=t_c0 + 61,
        )
        self.assertTrue(com_c2.committed)
        acc_c = ledger.record_send_accepted(
            com_c2.ticket,
            el.SendReceipt(send_nonce=com_c2.ticket.send_nonce, receipt_id="rcpt-5507"),
            now_ts=t_c0 + 62,
        )
        self.assertEqual(acc_c.state, "accepted")

    # Case 5 positive: manual reconciliation after prior proven failures retains consistent retry metadata.
    def test_positive_manual_reconciliation_after_proven_failures_preserves_valid_retry_state(self) -> None:
        _, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        # 1. allow_retry after 2 proven failures returns valid retry_wait (2, 2) -> pending (2, 2) -> (3, 4) -> latch.
        snap_a = make_snapshot(
            task=make_task(id="t_5508a008", current_run_id=5508),
            runs=(make_run(id=5508, task_id="t_5508a008"),),
        )
        due_a, _, dec_a = self._drive_proven_failures(ledger, snap_a, start_ts=t0, count=2)
        lease_a = self.acquire_or_fail(ledger, now_ts=due_a)
        res_a = ledger.reserve(lease_a, eval_snapshot(snap_a, now_ts=due_a), now_ts=due_a)
        self.assertTrue(res_a.reserved)
        com_a = ledger.commit_sending(
            lease_a,
            res_a.reservation,
            eval_snapshot(snap_a, now_ts=due_a + 1),
            now_ts=due_a + 1,
        )
        self.assertTrue(com_a.committed)
        self.assertEqual(
            ledger.record_send_unknown(com_a.ticket, reason="ambiguous_after_2", now_ts=due_a + 5).state,
            "unknown",
        )

        rec_a = ledger.reconcile_episode_manually(
            dec_a.episode.key,
            resolution="allow_retry",
            operator="rebecca",
            note="confirmed non-delivery after 2 retries",
            now_ts=due_a + 10,
        )
        self.assertTrue(rec_a.reconciled)
        self.assertEqual(rec_a.new_state, "retry_wait")
        after_allow = ledger.inspect_episode(dec_a.episode.key)
        self.assertIsNotNone(after_allow)
        self.assertEqual(after_allow.state, "retry_wait")
        self.assertEqual(after_allow.retry_count, 2)
        self.assertEqual(after_allow.backoff_intervals, 2)
        self.assertIsNotNone(after_allow.next_retry_at)

        res_a2 = ledger.reserve(lease_a, eval_snapshot(snap_a, now_ts=due_a + 11), now_ts=due_a + 11)
        self.assertTrue(res_a2.reserved)
        self.assertEqual(res_a2.reservation.retry_count, 2)
        pending_a2 = ledger.inspect_episode(dec_a.episode.key)
        self.assertIsNotNone(pending_a2)
        self.assertEqual(pending_a2.state, "pending")
        self.assertEqual(pending_a2.retry_count, 2)
        self.assertEqual(pending_a2.backoff_intervals, 2)
        com_a2 = ledger.commit_sending(
            lease_a,
            res_a2.reservation,
            eval_snapshot(snap_a, now_ts=due_a + 12),
            now_ts=due_a + 12,
        )
        self.assertTrue(com_a2.committed)
        out_a3 = ledger.record_transient_non_send(
            com_a2.ticket,
            reason="transient_3_post_allow_retry",
            proven_non_send=True,
            now_ts=due_a + 13,
        )
        self.assertEqual(out_a3.state, "retry_wait")
        self.assertEqual(out_a3.retry_count, 3)
        self.assertEqual(out_a3.backoff_intervals, 4)

        due_a3 = out_a3.next_retry_at
        lease_a3 = self.acquire_or_fail(ledger, now_ts=due_a3)
        res_a3 = ledger.reserve(lease_a3, eval_snapshot(snap_a, now_ts=due_a3), now_ts=due_a3)
        self.assertTrue(res_a3.reserved)
        com_a3 = ledger.commit_sending(
            lease_a3,
            res_a3.reservation,
            eval_snapshot(snap_a, now_ts=due_a3 + 1),
            now_ts=due_a3 + 1,
        )
        self.assertTrue(com_a3.committed)
        lat_a = ledger.record_transient_non_send(
            com_a3.ticket,
            reason="transient_4_post_allow_retry",
            proven_non_send=True,
            now_ts=due_a3 + 2,
        )
        self.assertEqual(lat_a.state, "latched")
        self.assertEqual(lat_a.retry_count, 4)

        # 2. Manual accepted and suppressed reconciliation on unknown episodes with prior proven failures remain valid.
        snap_b = make_snapshot(
            task=make_task(id="t_5509a009", current_run_id=5509),
            runs=(make_run(id=5509, task_id="t_5509a009"),),
        )
        due_b, _, dec_b = self._drive_proven_failures(ledger, snap_b, start_ts=due_a3 + 10, count=2)
        lease_b = self.acquire_or_fail(ledger, now_ts=due_b)
        res_b = ledger.reserve(lease_b, eval_snapshot(snap_b, now_ts=due_b), now_ts=due_b)
        self.assertTrue(res_b.reserved)
        com_b = ledger.commit_sending(
            lease_b,
            res_b.reservation,
            eval_snapshot(snap_b, now_ts=due_b + 1),
            now_ts=due_b + 1,
        )
        self.assertTrue(com_b.committed)
        self.assertEqual(
            ledger.record_send_unknown(com_b.ticket, reason="ambiguous_5509", now_ts=due_b + 5).state,
            "unknown",
        )
        rec_b = ledger.reconcile_episode_manually(
            dec_b.episode.key,
            resolution="accepted",
            operator="rebecca",
            note="delivered out of band after 2 retries",
            receipt_id="rcpt-man-5509",
            now_ts=due_b + 10,
        )
        self.assertTrue(rec_b.reconciled)
        self.assertEqual(rec_b.new_state, "accepted")
        self.assertEqual(ledger.inspect_episode(dec_b.episode.key).state, "accepted")
        self.assertEqual(
            ledger.reserve(lease_b, eval_snapshot(snap_b, now_ts=due_b + 11), now_ts=due_b + 11).status,
            "already_accepted",
        )

        snap_c = make_snapshot(
            task=make_task(id="t_5510a010", current_run_id=5510),
            runs=(make_run(id=5510, task_id="t_5510a010"),),
        )
        due_c, _, dec_c = self._drive_proven_failures(ledger, snap_c, start_ts=due_b + 20, count=2)
        lease_c = self.acquire_or_fail(ledger, now_ts=due_c)
        res_c = ledger.reserve(lease_c, eval_snapshot(snap_c, now_ts=due_c), now_ts=due_c)
        self.assertTrue(res_c.reserved)
        com_c = ledger.commit_sending(
            lease_c,
            res_c.reservation,
            eval_snapshot(snap_c, now_ts=due_c + 1),
            now_ts=due_c + 1,
        )
        self.assertTrue(com_c.committed)
        self.assertEqual(
            ledger.record_send_unknown(com_c.ticket, reason="ambiguous_5510", now_ts=due_c + 5).state,
            "unknown",
        )
        rec_c = ledger.reconcile_episode_manually(
            dec_c.episode.key,
            resolution="suppressed",
            operator="rebecca",
            note="suppressed after 2 retries",
            now_ts=due_c + 10,
        )
        self.assertTrue(rec_c.reconciled)
        self.assertEqual(rec_c.new_state, "reconciled_suppressed")
        self.assertEqual(ledger.inspect_episode(dec_c.episode.key).state, "reconciled_suppressed")
        self.assertEqual(
            ledger.reserve(lease_c, eval_snapshot(snap_c, now_ts=due_c + 11), now_ts=due_c + 11).status,
            "already_reconciled",
        )
        self.assertEqual(len(ledger.diagnostics().all_unresolved), 1)

    # Case 6a: downgrading stored retry_count from 3 to 1 in sending must fail closed before resolution.
    def test_corrupted_sending_downgraded_retry_count_before_non_send_resolution_fails_closed(self) -> None:
        conn, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        snap = make_snapshot(
            task=make_task(id="t_6601a001", current_run_id=6601),
            runs=(make_run(id=6601, task_id="t_6601a001"),),
        )
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        # Reach valid retry_wait (3, 4, due_ts) via API, then enter sending via due reserve + commit.
        due_ts, out3, dec = self._drive_proven_failures(ledger, snap, start_ts=t0, count=3)
        ep_key = dec.episode.key
        self.assertEqual((out3.state, out3.retry_count, out3.backoff_intervals, out3.next_retry_at), ("retry_wait", 3, 4, due_ts))

        lease = self.acquire_or_fail(ledger, now_ts=due_ts)
        res = ledger.reserve(lease, eval_snapshot(snap, now_ts=due_ts), now_ts=due_ts)
        self.assertTrue(res.reserved)
        self.assertIsNotNone(res.reservation)
        commit = ledger.commit_sending(
            lease,
            res.reservation,
            eval_snapshot(snap, now_ts=due_ts + 1),
            now_ts=due_ts + 1,
        )
        self.assertTrue(commit.committed)
        self.assertIsNotNone(commit.ticket)
        self.assertEqual(commit.ticket.retry_count, 3)

        persisted_before = ledger.inspect_episode(ep_key)
        self.assertIsNotNone(persisted_before)
        self.assertEqual(persisted_before.state, "sending")
        self.assertEqual(persisted_before.retry_count, 3)
        self.assertEqual(persisted_before.backoff_intervals, 4)
        self.assertEqual(persisted_before.next_retry_at, due_ts)
        self.assertEqual(persisted_before.send_nonce, commit.ticket.send_nonce)
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, reservation_token, "
                "send_nonce, sending_committed_at FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            ("sending", 3, 4, due_ts, None, commit.ticket.send_nonce, due_ts + 1),
        )

        # Inject fault AFTER entering sending: change only stored retry_count from 3 to 1.
        conn.execute(
            "UPDATE episodes SET retry_count = 1 WHERE episode_key = ?",
            (ep_key,),
        )
        conn.commit()

        # Proven non-send resolution must fail closed before mutating, normalizing, or advancing state.
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.record_transient_non_send(
                commit.ticket,
                reason="proven_non_send_after_corruption",
                proven_non_send=True,
                now_ts=due_ts + 2,
            )

        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, reservation_token, "
                "send_nonce, sending_committed_at FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            ("sending", 1, 4, due_ts, None, commit.ticket.send_nonce, due_ts + 1),
        )
        self.assertEqual(
            conn.execute("SELECT COUNT(*) FROM episodes WHERE state IN ('retry_wait', 'latched')").fetchone(),
            (0,),
        )
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.inspect_episode(ep_key)
        with self.assertRaises(el.LedgerInconsistentError):
            el.read_diagnostics(conn)

    # Case 6b: downgrading stored retry_count from 3 to 1 in unknown must fail closed before allow_retry.
    def test_corrupted_unknown_downgraded_retry_count_before_manual_allow_retry_fails_closed(self) -> None:
        conn, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        snap = make_snapshot(
            task=make_task(id="t_6602a002", current_run_id=6602),
            runs=(make_run(id=6602, task_id="t_6602a002"),),
        )
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        # Reach valid retry_wait (3, 4, due_ts) via API, then enter unknown via reserve -> commit -> unknown.
        due_ts, out3, dec = self._drive_proven_failures(ledger, snap, start_ts=t0, count=3)
        ep_key = dec.episode.key
        self.assertEqual((out3.state, out3.retry_count, out3.backoff_intervals, out3.next_retry_at), ("retry_wait", 3, 4, due_ts))

        lease = self.acquire_or_fail(ledger, now_ts=due_ts)
        res = ledger.reserve(lease, eval_snapshot(snap, now_ts=due_ts), now_ts=due_ts)
        self.assertTrue(res.reserved)
        commit = ledger.commit_sending(
            lease,
            res.reservation,
            eval_snapshot(snap, now_ts=due_ts + 1),
            now_ts=due_ts + 1,
        )
        self.assertTrue(commit.committed)
        unk = ledger.record_send_unknown(commit.ticket, reason="ambiguous_after_3", now_ts=due_ts + 5)
        self.assertEqual(unk.state, "unknown")
        self.assertEqual(unk.retry_count, 3)

        persisted_before = ledger.inspect_episode(ep_key)
        self.assertIsNotNone(persisted_before)
        self.assertEqual(persisted_before.state, "unknown")
        self.assertEqual(persisted_before.retry_count, 3)
        self.assertEqual(persisted_before.backoff_intervals, 4)
        self.assertEqual(persisted_before.next_retry_at, due_ts)
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, send_nonce, "
                "reconciled_by, reconciled_note FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            ("unknown", 3, 4, due_ts, commit.ticket.send_nonce, None, None),
        )

        # Inject fault AFTER entering unknown: change only stored retry_count from 3 to 1.
        conn.execute(
            "UPDATE episodes SET retry_count = 1 WHERE episode_key = ?",
            (ep_key,),
        )
        conn.commit()

        # Manual allow_retry must fail closed rather than normalizing backoff_intervals to 1 in retry_wait.
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.reconcile_episode_manually(
                ep_key,
                resolution="allow_retry",
                operator="rebecca",
                note="must reject corrupted unknown row",
                now_ts=due_ts + 10,
            )

        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, send_nonce, "
                "reconciled_by, reconciled_note FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            ("unknown", 1, 4, due_ts, commit.ticket.send_nonce, None, None),
        )
        self.assertEqual(
            conn.execute("SELECT COUNT(*) FROM episodes WHERE state = 'retry_wait'").fetchone(),
            (0,),
        )
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.inspect_episode(ep_key)
        with self.assertRaises(el.LedgerInconsistentError):
            el.read_diagnostics(conn)

    # Case 6c: downgrading stored retry_count from 3 to 1 in deferred_disabled must fail closed before reserve.
    def test_corrupted_deferred_disabled_downgraded_retry_count_before_reenabled_reserve_fails_closed(self) -> None:
        conn, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        snap = make_snapshot(
            task=make_task(id="t_6603a003", current_run_id=6603),
            runs=(make_run(id=6603, task_id="t_6603a003"),),
        )
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        # Reach valid retry_wait (3, 4, due_ts) via API, then enter deferred_disabled via proven missing config.
        due_ts, out3, dec = self._drive_proven_failures(ledger, snap, start_ts=t0, count=3)
        ep_key = dec.episode.key
        self.assertEqual((out3.state, out3.retry_count, out3.backoff_intervals, out3.next_retry_at), ("retry_wait", 3, 4, due_ts))

        lease = self.acquire_or_fail(ledger, now_ts=due_ts)
        res = ledger.reserve(lease, eval_snapshot(snap, now_ts=due_ts), now_ts=due_ts)
        self.assertTrue(res.reserved)
        commit = ledger.commit_sending(
            lease,
            res.reservation,
            eval_snapshot(snap, now_ts=due_ts + 1),
            now_ts=due_ts + 1,
        )
        self.assertTrue(commit.committed)
        deferred = ledger.record_missing_auth_or_config(
            commit.ticket,
            reason="missing_token_after_3",
            now_ts=due_ts + 2,
            proven_non_send=True,
        )
        self.assertIsNotNone(deferred)
        self.assertEqual(deferred.state, "deferred_disabled")
        self.assertEqual(deferred.retry_count, 3)
        self.assertTrue(ledger.diagnostics().disabled)

        # Re-enable ledger while storage is still valid so re-enabled reserve() is directly exercised after fault injection.
        self.assertTrue(
            ledger.repair_config(operator="ops", note="restored webhook secret", now_ts=due_ts + 5)
        )
        self.assertFalse(ledger.diagnostics().disabled)

        persisted_before = ledger.inspect_episode(ep_key)
        self.assertIsNotNone(persisted_before)
        self.assertEqual(persisted_before.state, "deferred_disabled")
        self.assertEqual(persisted_before.retry_count, 3)
        self.assertEqual(persisted_before.backoff_intervals, 4)
        self.assertEqual(persisted_before.next_retry_at, due_ts)
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, reservation_token, send_nonce "
                "FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            ("deferred_disabled", 3, 4, due_ts, None, None),
        )
        self.assertEqual(
            conn.execute("SELECT disabled FROM ledger_control WHERE singleton_id = 1").fetchone(),
            (0,),
        )

        # Inject fault AFTER entering deferred_disabled: change only stored retry_count from 3 to 1.
        conn.execute(
            "UPDATE episodes SET retry_count = 1 WHERE episode_key = ?",
            (ep_key,),
        )
        conn.commit()

        # Re-enabled reservation must fail closed without advancing deferred_disabled to pending.
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.reserve(lease, eval_snapshot(snap, now_ts=due_ts + 10), now_ts=due_ts + 10)

        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, reservation_token, send_nonce "
                "FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            ("deferred_disabled", 1, 4, due_ts, None, None),
        )
        self.assertEqual(
            conn.execute("SELECT COUNT(*) FROM episodes WHERE state IN ('pending', 'sending')").fetchone(),
            (0,),
        )
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.inspect_episode(ep_key)
        with self.assertRaises(el.LedgerInconsistentError):
            el.read_diagnostics(conn)

    # Case 6 positive: valid retained (3, 4, due_ts) siblings in sending, unknown, and deferred_disabled succeed.
    def test_positive_valid_retained_3_4_siblings_in_sending_unknown_and_deferred_disabled(self) -> None:
        conn, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL, pre_send_lease_seconds=60)
        ro_conn = self.open_conn(read_only=True, journal_mode=None)
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        # 1. Valid sending (3, 4, due_ts) -> proven non-send resolution latches cleanly at retry_count=4.
        snap_snd = make_snapshot(
            task=make_task(id="t_6604a004", current_run_id=6604),
            runs=(make_run(id=6604, task_id="t_6604a004"),),
        )
        due_snd, _, dec_snd = self._drive_proven_failures(ledger, snap_snd, start_ts=t0, count=3)
        lease_snd = self.acquire_or_fail(ledger, now_ts=due_snd)
        res_snd = ledger.reserve(lease_snd, eval_snapshot(snap_snd, now_ts=due_snd), now_ts=due_snd)
        self.assertTrue(res_snd.reserved)
        com_snd = ledger.commit_sending(
            lease_snd,
            res_snd.reservation,
            eval_snapshot(snap_snd, now_ts=due_snd + 1),
            now_ts=due_snd + 1,
        )
        self.assertTrue(com_snd.committed)
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at FROM episodes WHERE episode_key = ?",
                (dec_snd.episode.key,),
            ).fetchone(),
            ("sending", 3, 4, due_snd),
        )
        lat_snd = ledger.record_transient_non_send(
            com_snd.ticket,
            reason="valid_sending_final_non_send",
            proven_non_send=True,
            now_ts=due_snd + 2,
        )
        self.assertEqual((lat_snd.state, lat_snd.retry_count), ("latched", 4))

        # 2. Valid unknown (3, 4, due_ts) -> manual allow_retry preserves (3, 4) and next proven failure latches.
        snap_unk = make_snapshot(
            task=make_task(id="t_6605a005", current_run_id=6605),
            runs=(make_run(id=6605, task_id="t_6605a005"),),
        )
        due_unk, _, dec_unk = self._drive_proven_failures(ledger, snap_unk, start_ts=due_snd + 20, count=3)
        lease_unk = self.acquire_or_fail(ledger, now_ts=due_unk)
        res_unk = ledger.reserve(lease_unk, eval_snapshot(snap_unk, now_ts=due_unk), now_ts=due_unk)
        self.assertTrue(res_unk.reserved)
        com_unk = ledger.commit_sending(
            lease_unk,
            res_unk.reservation,
            eval_snapshot(snap_unk, now_ts=due_unk + 1),
            now_ts=due_unk + 1,
        )
        self.assertTrue(com_unk.committed)
        self.assertEqual(
            ledger.record_send_unknown(com_unk.ticket, reason="valid_ambiguous_after_3", now_ts=due_unk + 2).state,
            "unknown",
        )
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at FROM episodes WHERE episode_key = ?",
                (dec_unk.episode.key,),
            ).fetchone(),
            ("unknown", 3, 4, due_unk),
        )
        allow_unk = ledger.reconcile_episode_manually(
            dec_unk.episode.key,
            resolution="allow_retry",
            operator="rebecca",
            note="valid sibling allow_retry",
            now_ts=due_unk + 5,
        )
        self.assertTrue(allow_unk.reconciled)
        self.assertEqual(allow_unk.new_state, "retry_wait")
        res_unk2 = ledger.reserve(lease_unk, eval_snapshot(snap_unk, now_ts=due_unk + 6), now_ts=due_unk + 6)
        self.assertTrue(res_unk2.reserved)
        self.assertEqual(res_unk2.reservation.retry_count, 3)
        com_unk2 = ledger.commit_sending(
            lease_unk,
            res_unk2.reservation,
            eval_snapshot(snap_unk, now_ts=due_unk + 7),
            now_ts=due_unk + 7,
        )
        self.assertTrue(com_unk2.committed)
        lat_unk = ledger.record_transient_non_send(
            com_unk2.ticket,
            reason="valid_unknown_final_non_send",
            proven_non_send=True,
            now_ts=due_unk + 8,
        )
        self.assertEqual((lat_unk.state, lat_unk.retry_count), ("latched", 4))

        # 3. Valid deferred_disabled (3, 4, due_ts) -> disabled diagnostics, repair, expired pending discard, then latch.
        snap_def = make_snapshot(
            task=make_task(id="t_6606a006", current_run_id=6606),
            runs=(make_run(id=6606, task_id="t_6606a006"),),
        )
        due_def, _, dec_def = self._drive_proven_failures(ledger, snap_def, start_ts=due_unk + 20, count=3)
        lease_def = self.acquire_or_fail(ledger, now_ts=due_def)
        res_def = ledger.reserve(lease_def, eval_snapshot(snap_def, now_ts=due_def), now_ts=due_def)
        self.assertTrue(res_def.reserved)
        com_def = ledger.commit_sending(
            lease_def,
            res_def.reservation,
            eval_snapshot(snap_def, now_ts=due_def + 1),
            now_ts=due_def + 1,
        )
        self.assertTrue(com_def.committed)
        def_out = ledger.record_missing_auth_or_config(
            com_def.ticket,
            reason="valid_missing_auth_after_3",
            now_ts=due_def + 2,
            proven_non_send=True,
        )
        self.assertIsNotNone(def_out)
        self.assertEqual((def_out.state, def_out.retry_count), ("deferred_disabled", 3))
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at FROM episodes WHERE episode_key = ?",
                (dec_def.episode.key,),
            ).fetchone(),
            ("deferred_disabled", 3, 4, due_def),
        )

        diag_disabled = el.read_diagnostics(ro_conn)
        self.assertTrue(diag_disabled.disabled)
        self.assertEqual(diag_disabled.disabled_reason, "valid_missing_auth_after_3")
        blocked_def = ledger.reserve(lease_def, eval_snapshot(snap_def, now_ts=due_def + 3), now_ts=due_def + 3)
        self.assertFalse(blocked_def.reserved)
        self.assertEqual(blocked_def.status, "disabled_missing_config")

        self.assertTrue(
            ledger.repair_config(operator="ops", note="restored config for valid sibling", now_ts=due_def + 5)
        )
        res_def2 = ledger.reserve(lease_def, eval_snapshot(snap_def, now_ts=due_def + 10), now_ts=due_def + 10)
        self.assertTrue(res_def2.reserved)
        self.assertEqual(res_def2.reservation.retry_count, 3)

        # Let the re-enabled pending lease expire -> discarded back to retry_wait (3, 4, due_def), then complete.
        expired_def = ledger.commit_sending(
            lease_def,
            res_def2.reservation,
            eval_snapshot(snap_def, now_ts=due_def + 70),
            now_ts=due_def + 70,
        )
        self.assertFalse(expired_def.committed)
        self.assertEqual(expired_def.status, "discarded_stale_lease")
        reverted_def = ledger.inspect_episode(dec_def.episode.key)
        self.assertIsNotNone(reverted_def)
        self.assertEqual((reverted_def.state, reverted_def.retry_count, reverted_def.backoff_intervals), ("retry_wait", 3, 4))

        res_def3 = ledger.reserve(lease_def, eval_snapshot(snap_def, now_ts=due_def + 71), now_ts=due_def + 71)
        self.assertTrue(res_def3.reserved)
        com_def3 = ledger.commit_sending(
            lease_def,
            res_def3.reservation,
            eval_snapshot(snap_def, now_ts=due_def + 72),
            now_ts=due_def + 72,
        )
        self.assertTrue(com_def3.committed)
        lat_def = ledger.record_transient_non_send(
            com_def3.ticket,
            reason="valid_deferred_final_non_send",
            proven_non_send=True,
            now_ts=due_def + 73,
        )
        self.assertEqual((lat_def.state, lat_def.retry_count), ("latched", 4))

    # Case 6 positive: fresh (0, None, None) retained states, disabled diagnostics, expired pending, and manual controls.
    def test_positive_fresh_retained_states_disabled_diagnostics_expired_pending_and_manual_controls(self) -> None:
        conn, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL, pre_send_lease_seconds=60)
        ro_conn = self.open_conn(read_only=True, journal_mode=None)
        t0 = BASE_TS + INACTIVITY_THRESHOLD
        lease = self.acquire_or_fail(ledger, now_ts=t0)

        snap_def = make_snapshot(
            task=make_task(id="t_6607a007", current_run_id=6607),
            runs=(make_run(id=6607, task_id="t_6607a007"),),
        )
        snap_unk_retry = make_snapshot(
            task=make_task(id="t_6608a008", current_run_id=6608),
            runs=(make_run(id=6608, task_id="t_6608a008"),),
        )
        snap_unk_acc = make_snapshot(
            task=make_task(id="t_6609a009", current_run_id=6609),
            runs=(make_run(id=6609, task_id="t_6609a009"),),
        )
        snap_unk_sup = make_snapshot(
            task=make_task(id="t_6610a010", current_run_id=6610),
            runs=(make_run(id=6610, task_id="t_6610a010"),),
        )

        # Fresh expired pending replacement -> fresh sending (0, None, None).
        dec_def = eval_snapshot(snap_def, now_ts=t0)
        res_def1 = ledger.reserve(lease, dec_def, now_ts=t0)
        self.assertTrue(res_def1.reserved)
        res_def2 = ledger.reserve(lease, eval_snapshot(snap_def, now_ts=t0 + 60), now_ts=t0 + 60)
        self.assertTrue(res_def2.reserved)
        self.assertEqual(res_def2.reservation.retry_count, 0)
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at FROM episodes WHERE episode_key = ?",
                (dec_def.episode.key,),
            ).fetchone(),
            ("pending", 0, None, None),
        )
        com_def = ledger.commit_sending(
            lease,
            res_def2.reservation,
            eval_snapshot(snap_def, now_ts=t0 + 61),
            now_ts=t0 + 61,
        )
        self.assertTrue(com_def.committed)
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at FROM episodes WHERE episode_key = ?",
                (dec_def.episode.key,),
            ).fetchone(),
            ("sending", 0, None, None),
        )

        # Fresh unknown episodes for manual accepted/suppressed controls.
        dec_acc = eval_snapshot(snap_unk_acc, now_ts=t0 + 62)
        res_acc = ledger.reserve(lease, dec_acc, now_ts=t0 + 62)
        self.assertTrue(res_acc.reserved)
        com_acc = ledger.commit_sending(lease, res_acc.reservation, dec_acc, now_ts=t0 + 63)
        self.assertTrue(com_acc.committed)
        self.assertEqual(
            ledger.record_send_unknown(com_acc.ticket, reason="fresh_unk_acc", now_ts=t0 + 63).state,
            "unknown",
        )

        dec_sup = eval_snapshot(snap_unk_sup, now_ts=t0 + 64)
        res_sup = ledger.reserve(lease, dec_sup, now_ts=t0 + 64)
        self.assertTrue(res_sup.reserved)
        com_sup = ledger.commit_sending(lease, res_sup.reservation, dec_sup, now_ts=t0 + 65)
        self.assertTrue(com_sup.committed)
        self.assertEqual(
            ledger.record_send_unknown(com_sup.ticket, reason="fresh_unk_sup", now_ts=t0 + 65).state,
            "unknown",
        )

        # Fresh unproven missing auth -> unknown (0, None, None) + disabled; fresh proven -> deferred_disabled (0, None, None).
        dec_retry = eval_snapshot(snap_unk_retry, now_ts=t0 + 66)
        res_retry = ledger.reserve(lease, dec_retry, now_ts=t0 + 66)
        self.assertTrue(res_retry.reserved)
        com_retry = ledger.commit_sending(lease, res_retry.reservation, dec_retry, now_ts=t0 + 67)
        self.assertTrue(com_retry.committed)
        unk_dis = ledger.record_missing_auth_or_config(
            com_retry.ticket,
            reason="fresh_missing_auth_unproven",
            now_ts=t0 + 68,
            proven_non_send=False,
        )
        self.assertIsNotNone(unk_dis)
        self.assertEqual(unk_dis.state, "unknown")

        def_dis = ledger.record_missing_auth_or_config(
            com_def.ticket,
            reason="fresh_missing_auth_proven",
            now_ts=t0 + 69,
            proven_non_send=True,
        )
        self.assertIsNotNone(def_dis)
        self.assertEqual(def_dis.state, "deferred_disabled")
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at FROM episodes WHERE episode_key = ?",
                (dec_def.episode.key,),
            ).fetchone(),
            ("deferred_disabled", 0, None, None),
        )
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at FROM episodes WHERE episode_key = ?",
                (dec_retry.episode.key,),
            ).fetchone(),
            ("unknown", 0, None, None),
        )

        # Disabled diagnostics must remain readable and continue surfacing unresolved unknown after 2 stalled scans.
        diag0 = el.read_diagnostics(ro_conn)
        self.assertTrue(diag0.disabled)
        self.assertEqual(diag0.disabled_reason, "fresh_missing_auth_proven")
        self.assertEqual(len(diag0.all_unresolved), 3)
        self.assertEqual(diag0.surfaced_unresolved, ())

        t1 = t0 + 66 + SCAN_INTERVAL
        lease = self.acquire_or_fail(ledger, now_ts=t1)
        scan1 = ledger.reserve(lease, eval_snapshot(snap_unk_retry, now_ts=t1), now_ts=t1)
        self.assertFalse(scan1.reserved)
        self.assertEqual(scan1.status, "disabled_missing_config")
        self.assertEqual(scan1.stalled_scans_since_unresolved, 1)

        t2 = t0 + 66 + 2 * SCAN_INTERVAL
        lease = self.acquire_or_fail(ledger, now_ts=t2)
        scan2 = ledger.reserve(lease, eval_snapshot(snap_unk_retry, now_ts=t2), now_ts=t2)
        self.assertFalse(scan2.reserved)
        self.assertEqual(scan2.status, "disabled_missing_config")
        self.assertEqual(scan2.stalled_scans_since_unresolved, 2)

        diag2 = el.read_diagnostics(ro_conn)
        self.assertTrue(diag2.disabled)
        self.assertEqual(len(diag2.surfaced_unresolved), 1)
        self.assertEqual(diag2.surfaced_unresolved[0].episode_key, dec_retry.episode.key)

        # Repair config -> fresh deferred_disabled reserves cleanly and accepts.
        self.assertTrue(ledger.repair_config(operator="ops", note="repaired fresh", now_ts=t2 + 10))
        res_def3 = ledger.reserve(lease, eval_snapshot(snap_def, now_ts=t2 + 11), now_ts=t2 + 11)
        self.assertTrue(res_def3.reserved)
        self.assertEqual(res_def3.reservation.retry_count, 0)
        com_def3 = ledger.commit_sending(
            lease,
            res_def3.reservation,
            eval_snapshot(snap_def, now_ts=t2 + 12),
            now_ts=t2 + 12,
        )
        self.assertTrue(com_def3.committed)
        self.assertEqual(
            ledger.record_send_accepted(
                com_def3.ticket,
                el.SendReceipt(send_nonce=com_def3.ticket.send_nonce, receipt_id="rcpt-6607"),
                now_ts=t2 + 13,
            ).state,
            "accepted",
        )

        # Manual controls on fresh unknown episodes: allow_retry, accepted, and suppressed.
        r_retry = ledger.reconcile_episode_manually(
            dec_retry.episode.key,
            resolution="allow_retry",
            operator="rebecca",
            note="fresh non-delivery confirmed",
            now_ts=t2 + 14,
        )
        self.assertTrue(r_retry.reconciled)
        self.assertIsNone(r_retry.new_state)
        self.assertIsNone(ledger.inspect_episode(dec_retry.episode.key))
        res_retry2 = ledger.reserve(lease, eval_snapshot(snap_unk_retry, now_ts=t2 + 15), now_ts=t2 + 15)
        self.assertTrue(res_retry2.reserved)
        self.assertEqual(res_retry2.reservation.retry_count, 0)
        com_retry2 = ledger.commit_sending(
            lease,
            res_retry2.reservation,
            eval_snapshot(snap_unk_retry, now_ts=t2 + 16),
            now_ts=t2 + 16,
        )
        self.assertTrue(com_retry2.committed)
        self.assertEqual(
            ledger.record_send_accepted(
                com_retry2.ticket,
                el.SendReceipt(send_nonce=com_retry2.ticket.send_nonce, receipt_id="rcpt-6608"),
                now_ts=t2 + 17,
            ).state,
            "accepted",
        )

        r_acc = ledger.reconcile_episode_manually(
            dec_acc.episode.key,
            resolution="accepted",
            operator="rebecca",
            note="fresh manual accepted",
            receipt_id="rcpt-man-6609",
            now_ts=t2 + 18,
        )
        self.assertTrue(r_acc.reconciled)
        self.assertEqual(r_acc.new_state, "accepted")
        self.assertEqual(
            ledger.reserve(lease, eval_snapshot(snap_unk_acc, now_ts=t2 + 19), now_ts=t2 + 19).status,
            "already_accepted",
        )

        r_sup = ledger.reconcile_episode_manually(
            dec_sup.episode.key,
            resolution="suppressed",
            operator="rebecca",
            note="fresh manual suppressed",
            now_ts=t2 + 20,
        )
        self.assertTrue(r_sup.reconciled)
        self.assertEqual(r_sup.new_state, "reconciled_suppressed")
        self.assertEqual(
            ledger.reserve(lease, eval_snapshot(snap_unk_sup, now_ts=t2 + 21), now_ts=t2 + 21).status,
            "already_reconciled",
        )

        diag_final = el.read_diagnostics(ro_conn)
        self.assertFalse(diag_final.disabled)
        self.assertEqual(diag_final.all_unresolved, ())
        self.assertEqual(diag_final.surfaced_unresolved, ())

    # Case 7: mutating only state from retry_wait to deferred_disabled before due must fail closed.
    def test_corrupted_pre_due_deferred_disabled_before_early_reserve_fails_closed(self) -> None:
        conn, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        snap = make_snapshot(
            task=make_task(id="t_7701a001", current_run_id=7701),
            runs=(make_run(id=7701, task_id="t_7701a001"),),
        )
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        # Reach valid retry_wait (3, 4, future due_ts) via real API.
        due_ts, out3, dec = self._drive_proven_failures(ledger, snap, start_ts=t0, count=3)
        ep_key = dec.episode.key
        self.assertEqual(
            (out3.state, out3.retry_count, out3.backoff_intervals, out3.next_retry_at),
            ("retry_wait", 3, 4, due_ts),
        )

        persisted_before = ledger.inspect_episode(ep_key)
        self.assertIsNotNone(persisted_before)
        self.assertEqual(persisted_before.state, "retry_wait")
        self.assertEqual(persisted_before.retry_count, 3)
        self.assertEqual(persisted_before.backoff_intervals, 4)
        self.assertEqual(persisted_before.next_retry_at, due_ts)
        self.assertEqual(persisted_before.outcome_reason, "proven_transient_3")
        self.assertIsNone(persisted_before.reservation_token)
        self.assertIsNone(persisted_before.send_nonce)
        fail3_ts = persisted_before.updated_at
        self.assertLess(fail3_ts, due_ts)

        # Acquire a valid scanner lease before fault injection so early reserve() is exercised directly.
        early_ts = due_ts - 60
        self.assertGreater(early_ts, fail3_ts)
        self.assertLess(early_ts, due_ts)
        lease = self.acquire_or_fail(ledger, now_ts=early_ts)

        # Confirm normal pre-due retry_wait blocks reservation without mutating stored values.
        pre_due = ledger.reserve(lease, eval_snapshot(snap, now_ts=early_ts), now_ts=early_ts)
        self.assertFalse(pre_due.reserved)
        self.assertEqual(pre_due.status, "retry_backoff_active")
        self.assertEqual(pre_due.next_retry_at, due_ts)

        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, updated_at, outcome_reason, "
                "reservation_token, reserved_at, pending_lease_expires_at, send_nonce, sending_committed_at "
                "FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            (
                "retry_wait",
                3,
                4,
                due_ts,
                fail3_ts,
                "proven_transient_3",
                None,
                None,
                None,
                None,
                None,
            ),
        )
        self.assertEqual(
            conn.execute("SELECT disabled FROM ledger_control WHERE singleton_id = 1").fetchone(),
            (0,),
        )

        # Inject fault before due_ts: change ONLY state to deferred_disabled.
        conn.execute(
            "UPDATE episodes SET state = 'deferred_disabled' WHERE episode_key = ?",
            (ep_key,),
        )
        conn.commit()

        # Early reservation must fail closed rather than bypassing the 4-interval retry backoff.
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.reserve(lease, eval_snapshot(snap, now_ts=early_ts), now_ts=early_ts)

        # Confirm faulty row is completely unchanged with no reservation, ticket, or state mutation.
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, updated_at, outcome_reason, "
                "reservation_token, reserved_at, pending_lease_expires_at, send_nonce, sending_committed_at "
                "FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            (
                "deferred_disabled",
                3,
                4,
                due_ts,
                fail3_ts,
                "proven_transient_3",
                None,
                None,
                None,
                None,
                None,
            ),
        )
        self.assertEqual(
            conn.execute("SELECT COUNT(*) FROM episodes WHERE state IN ('pending', 'sending')").fetchone(),
            (0,),
        )
        self.assertEqual(
            conn.execute("SELECT disabled FROM ledger_control WHERE singleton_id = 1").fetchone(),
            (0,),
        )
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.inspect_episode(ep_key)
        with self.assertRaises(el.LedgerInconsistentError):
            el.read_diagnostics(conn)

    # Case 7 positive: legitimate already-due reservation -> disabled deferral -> repaired re-enable succeeds.
    def test_positive_already_due_reservation_deferred_disabled_and_repaired_reenable_succeeds(self) -> None:
        conn, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        ro_conn = self.open_conn(read_only=True, journal_mode=None)
        snap = make_snapshot(
            task=make_task(id="t_7702a002", current_run_id=7702),
            runs=(make_run(id=7702, task_id="t_7702a002"),),
        )
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        due_ts, out3, dec = self._drive_proven_failures(ledger, snap, start_ts=t0, count=3)
        ep_key = dec.episode.key
        self.assertEqual(
            (out3.state, out3.retry_count, out3.backoff_intervals, out3.next_retry_at),
            ("retry_wait", 3, 4, due_ts),
        )

        # Normal pre-due wait remains active before due_ts.
        early_ts = due_ts - 60
        lease_early = self.acquire_or_fail(ledger, now_ts=early_ts)
        early_res = ledger.reserve(lease_early, eval_snapshot(snap, now_ts=early_ts), now_ts=early_ts)
        self.assertFalse(early_res.reserved)
        self.assertEqual(early_res.status, "retry_backoff_active")
        self.assertEqual(early_res.next_retry_at, due_ts)

        # Legitimate already-due reservation -> commit sending -> proven non-send disabled deferral.
        lease_due = self.acquire_or_fail(ledger, now_ts=due_ts)
        res_due = ledger.reserve(lease_due, eval_snapshot(snap, now_ts=due_ts), now_ts=due_ts)
        self.assertTrue(res_due.reserved)
        self.assertIsNotNone(res_due.reservation)
        self.assertEqual(res_due.reservation.retry_count, 3)

        com_due = ledger.commit_sending(
            lease_due,
            res_due.reservation,
            eval_snapshot(snap, now_ts=due_ts + 1),
            now_ts=due_ts + 1,
        )
        self.assertTrue(com_due.committed)
        self.assertIsNotNone(com_due.ticket)
        self.assertEqual(com_due.ticket.retry_count, 3)

        def_out = ledger.record_missing_auth_or_config(
            com_due.ticket,
            reason="missing_config_after_due",
            now_ts=due_ts + 2,
            proven_non_send=True,
        )
        self.assertIsNotNone(def_out)
        self.assertEqual((def_out.state, def_out.retry_count), ("deferred_disabled", 3))
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, updated_at, "
                "reservation_token, send_nonce FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            ("deferred_disabled", 3, 4, due_ts, due_ts + 2, None, None),
        )

        # Read-only diagnostics and inspection succeed while disabled; reservation stays blocked until repaired.
        diag_disabled = el.read_diagnostics(ro_conn)
        self.assertTrue(diag_disabled.disabled)
        self.assertEqual(diag_disabled.disabled_reason, "missing_config_after_due")
        inspected = ledger.inspect_episode(ep_key)
        self.assertIsNotNone(inspected)
        self.assertEqual(
            (inspected.state, inspected.retry_count, inspected.backoff_intervals, inspected.next_retry_at),
            ("deferred_disabled", 3, 4, due_ts),
        )
        blocked = ledger.reserve(lease_due, eval_snapshot(snap, now_ts=due_ts + 3), now_ts=due_ts + 3)
        self.assertFalse(blocked.reserved)
        self.assertEqual(blocked.status, "disabled_missing_config")

        # Explicit config repair allows re-enabled reservation, commit, and acceptance while preserving retry_count=3.
        self.assertTrue(
            ledger.repair_config(operator="ops", note="restored config", now_ts=due_ts + 5)
        )
        self.assertFalse(el.read_diagnostics(ro_conn).disabled)

        res_re = ledger.reserve(lease_due, eval_snapshot(snap, now_ts=due_ts + 10), now_ts=due_ts + 10)
        self.assertTrue(res_re.reserved)
        self.assertIsNotNone(res_re.reservation)
        self.assertEqual(res_re.reservation.retry_count, 3)

        com_re = ledger.commit_sending(
            lease_due,
            res_re.reservation,
            eval_snapshot(snap, now_ts=due_ts + 11),
            now_ts=due_ts + 11,
        )
        self.assertTrue(com_re.committed)
        self.assertIsNotNone(com_re.ticket)
        self.assertEqual(com_re.ticket.retry_count, 3)

        acc = ledger.record_send_accepted(
            com_re.ticket,
            el.SendReceipt(send_nonce=com_re.ticket.send_nonce, receipt_id="rcpt-7702"),
            now_ts=due_ts + 12,
        )
        self.assertEqual((acc.state, acc.retry_count), ("accepted", 3))

    # Case 8: mutating only next_retry_at on retained pending past reserved_at and commit_ts must fail closed.
    def test_corrupted_retained_pending_future_next_retry_at_before_commit_fails_closed(self) -> None:
        conn, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        snap = make_snapshot(
            task=make_task(id="t_7801a001", current_run_id=7801),
            runs=(make_run(id=7801, task_id="t_7801a001"),),
        )
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        # Reach legitimate retry_wait (3, 4, due_ts) via real offline API.
        due_ts, out3, dec = self._drive_proven_failures(ledger, snap, start_ts=t0, count=3)
        ep_key = dec.episode.key
        self.assertEqual(
            (out3.state, out3.retry_count, out3.backoff_intervals, out3.next_retry_at),
            ("retry_wait", 3, 4, due_ts),
        )

        # Acquire valid scanner lease at due_ts and reserve legitimate retained pending row.
        lease = self.acquire_or_fail(ledger, now_ts=due_ts)
        res = ledger.reserve(lease, eval_snapshot(snap, now_ts=due_ts), now_ts=due_ts)
        self.assertTrue(res.reserved)
        self.assertEqual(res.status, "reserved")
        self.assertIsNotNone(res.reservation)
        reservation = res.reservation
        self.assertEqual(reservation.episode_key, ep_key)
        self.assertEqual(reservation.retry_count, 3)
        self.assertEqual(reservation.reserved_at, due_ts)
        self.assertEqual(reservation.lease_expires_at, due_ts + 60)
        self.assertTrue(reservation.reservation_token)

        # Verify persisted count, state, retained deadline, reservation, lease, and token before mutation.
        persisted_before = ledger.inspect_episode(ep_key)
        self.assertIsNotNone(persisted_before)
        self.assertEqual(persisted_before.state, "pending")
        self.assertEqual(persisted_before.retry_count, 3)
        self.assertEqual(persisted_before.backoff_intervals, 4)
        self.assertEqual(persisted_before.next_retry_at, due_ts)
        self.assertEqual(persisted_before.scanner_id, lease.scanner_id)
        self.assertEqual(persisted_before.scanner_generation, lease.generation)
        self.assertEqual(persisted_before.reservation_token, reservation.reservation_token)
        self.assertEqual(persisted_before.reserved_at, due_ts)
        self.assertEqual(persisted_before.pending_lease_expires_at, due_ts + 60)
        self.assertEqual(persisted_before.updated_at, due_ts)
        self.assertEqual(persisted_before.outcome_reason, "proven_transient_3")
        self.assertIsNone(persisted_before.send_nonce)
        self.assertIsNone(persisted_before.sending_committed_at)
        self.assertIsNone(persisted_before.receipt_id)

        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, scanner_id, "
                "scanner_generation, reservation_token, reserved_at, pending_lease_expires_at, "
                "send_nonce, sending_committed_at, receipt_id, updated_at, outcome_reason "
                "FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            (
                "pending",
                3,
                4,
                due_ts,
                lease.scanner_id,
                lease.generation,
                reservation.reservation_token,
                due_ts,
                due_ts + 60,
                None,
                None,
                None,
                due_ts,
                "proven_transient_3",
            ),
        )
        self.assertEqual(
            conn.execute(
                "SELECT state, scanner_id, generation, lease_expires_at FROM shards WHERE shard_id = ?",
                (lease.shard_id,),
            ).fetchone(),
            ("active", lease.scanner_id, lease.generation, lease.lease_expires_at),
        )

        # Hold commit time and both scanner/pending leases valid.
        commit_ts = due_ts + 1
        self.assertGreater(commit_ts, reservation.reserved_at)
        self.assertLess(commit_ts, reservation.lease_expires_at)
        self.assertLess(commit_ts, lease.lease_expires_at)

        # Mutate ONLY next_retry_at to a valid timestamp later than both reserved_at and commit_ts.
        mutated_next_retry_at = due_ts + 30
        self.assertGreater(mutated_next_retry_at, reservation.reserved_at)
        self.assertGreater(mutated_next_retry_at, commit_ts)
        self.assertLess(mutated_next_retry_at, reservation.lease_expires_at)

        conn.execute(
            "UPDATE episodes SET next_retry_at = ? WHERE episode_key = ?",
            (mutated_next_retry_at, ep_key),
        )
        conn.commit()

        # commit_sending must fail closed with LedgerInconsistentError before issuing any SendTicket.
        fresh_dec = eval_snapshot(snap, now_ts=commit_ts)
        self.assertTrue(fresh_dec.eligible)
        with self.assertRaises(el.LedgerInconsistentError):
            ledger.commit_sending(lease, reservation, fresh_dec, now_ts=commit_ts)

        # Confirm pending row remains completely unchanged with no sending state or nonce committed.
        self.assertFalse(conn.in_transaction)
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, scanner_id, "
                "scanner_generation, reservation_token, reserved_at, pending_lease_expires_at, "
                "send_nonce, sending_committed_at, receipt_id, updated_at, outcome_reason "
                "FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            (
                "pending",
                3,
                4,
                mutated_next_retry_at,
                lease.scanner_id,
                lease.generation,
                reservation.reservation_token,
                due_ts,
                due_ts + 60,
                None,
                None,
                None,
                due_ts,
                "proven_transient_3",
            ),
        )
        self.assertEqual(
            conn.execute("SELECT COUNT(*) FROM episodes WHERE state = 'sending'").fetchone(),
            (0,),
        )
        self.assertEqual(
            conn.execute("SELECT COUNT(*) FROM episodes WHERE send_nonce IS NOT NULL").fetchone(),
            (0,),
        )
        self.assertEqual(
            conn.execute("SELECT COUNT(*) FROM episodes WHERE state = 'pending'").fetchone(),
            (1,),
        )

    # Case 8 positive: valid retained pending at due under identical conditions without deadline alteration commits.
    def test_positive_retained_pending_at_due_without_deadline_alteration_commits(self) -> None:
        conn, ledger = self.make_ledger(scan_interval_seconds=SCAN_INTERVAL)
        snap = make_snapshot(
            task=make_task(id="t_7802a002", current_run_id=7802),
            runs=(make_run(id=7802, task_id="t_7802a002"),),
        )
        t0 = BASE_TS + INACTIVITY_THRESHOLD

        due_ts, out3, dec = self._drive_proven_failures(ledger, snap, start_ts=t0, count=3)
        ep_key = dec.episode.key
        self.assertEqual(
            (out3.state, out3.retry_count, out3.backoff_intervals, out3.next_retry_at),
            ("retry_wait", 3, 4, due_ts),
        )

        lease = self.acquire_or_fail(ledger, now_ts=due_ts)
        res = ledger.reserve(lease, eval_snapshot(snap, now_ts=due_ts), now_ts=due_ts)
        self.assertTrue(res.reserved)
        self.assertEqual(res.status, "reserved")
        self.assertIsNotNone(res.reservation)
        reservation = res.reservation
        self.assertEqual(reservation.retry_count, 3)
        self.assertEqual(reservation.reserved_at, due_ts)
        self.assertEqual(reservation.lease_expires_at, due_ts + 60)

        commit_ts = due_ts + 1
        self.assertGreater(commit_ts, reservation.reserved_at)
        self.assertLess(commit_ts, reservation.lease_expires_at)
        self.assertLess(commit_ts, lease.lease_expires_at)

        fresh_dec = eval_snapshot(snap, now_ts=commit_ts)
        self.assertTrue(fresh_dec.eligible)
        commit = ledger.commit_sending(lease, reservation, fresh_dec, now_ts=commit_ts)
        self.assertTrue(commit.committed)
        self.assertEqual(commit.status, "committed_sending")
        self.assertIsNotNone(commit.ticket)
        self.assertEqual(commit.ticket.episode_key, ep_key)
        self.assertEqual(commit.ticket.retry_count, 3)
        self.assertEqual(commit.ticket.committed_at, commit_ts)
        self.assertTrue(commit.ticket.send_nonce)

        self.assertFalse(conn.in_transaction)
        self.assertEqual(
            conn.execute(
                "SELECT state, retry_count, backoff_intervals, next_retry_at, scanner_id, "
                "scanner_generation, reservation_token, reserved_at, pending_lease_expires_at, "
                "send_nonce, sending_committed_at, receipt_id, updated_at, outcome_reason "
                "FROM episodes WHERE episode_key = ?",
                (ep_key,),
            ).fetchone(),
            (
                "sending",
                3,
                4,
                due_ts,
                lease.scanner_id,
                lease.generation,
                None,
                due_ts,
                None,
                commit.ticket.send_nonce,
                commit_ts,
                None,
                commit_ts,
                "proven_transient_3",
            ),
        )
        inspected = ledger.inspect_episode(ep_key)
        self.assertIsNotNone(inspected)
        self.assertEqual(
            (inspected.state, inspected.retry_count, inspected.backoff_intervals, inspected.next_retry_at),
            ("sending", 3, 4, due_ts),
        )


if __name__ == "__main__":
    unittest.main()
