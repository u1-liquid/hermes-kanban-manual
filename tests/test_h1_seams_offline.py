"""Offline plugin-seam unit tests for handoff.py and watchdog.py.

Covers plugin seam invariants (stdlib Python only, synthetic profiles/clock, isolated TMPDIR):
- SQLiteHandoffStore.sync_task_state (single-transaction upsert + atomic principal
  replacement, same-run progress preservation, run-change reset with monotonic
  progress_seq, idempotence, owner-change owner_mismatch, seed_task byte-unchanged).
- OfflineHandoffService(..., reminder_recipient=None) filtering in scan_reminders
  without reading or writing sender_scan_state, preserving default behaviour when None.
- Prior-attempt guard label (prior_attempt_status_unreadable on list_attempts read
  error; prior_attempt_unknown preserved on real prior unknown; fail-closed no-send).
- H1Coordinator.scan_h1_once(...) H1-only entry without EpisodeLedger or
  runner.lock, reusing scan_once prologue (_stopped, non-blocking _scan_lock,
  read_clock, check_dispatcher_guard) over a narrow runtime.
"""

from __future__ import annotations

import ast
import contextlib
import hashlib
import inspect
import os
from pathlib import Path
import sqlite3
import tempfile
import textwrap
import threading
import unittest

import card_predicate as cp
import episode_ledger as el
import handoff
import watchdog


BASE_TS = 1_700_400_000
SCAN_CADENCE = 600

BOARD_MAIN = "board-syn-main"
TENANT_MAIN = "tenant-syn-main"
TASK_1 = "t_a1b2c3d4"
TASK_2 = "t_e5f60718"

OWNER_A = "syn-owner-a"
OWNER_B = "syn-owner-b"
RECIP_A = "syn-recip-a"
RECIP_B = "syn-recip-b"
RECIP_C = "syn-recip-c"
PERSONA_1 = "persona-syn-helper"

# Exact verbatim baseline source of SQLiteHandoffStore.seed_task.
_EXPECTED_HSC_SEED_TASK_SOURCE = (
    '    def seed_task(\n'
    '        self,\n'
    '        *,\n'
    '        board_id: str,\n'
    '        tenant_id: str,\n'
    '        task_id: str,\n'
    '        current_manual_run_id: int,\n'
    '        owner_id: str,\n'
    '        status: str = "in_progress",\n'
    '        claim_token: str | None = "claim-1",\n'
    '        hold_reason: str | None = None,\n'
    '        eligible_recipients: Iterable[str] = (),\n'
    '        personas: Iterable[str] = (),\n'
    '    ) -> None:\n'
    '        _validate_identifier(board_id, "board_id")\n'
    '        _validate_identifier(tenant_id, "tenant_id")\n'
    '        _validate_identifier(task_id, "task_id")\n'
    '        _require_strict_pos_int(current_manual_run_id, "current_manual_run_id")\n'
    '        _validate_principal_token(owner_id, "owner_id")\n'
    '        _validate_identifier(status, "status")\n'
    '        if claim_token is not None:\n'
    '            _validate_identifier(claim_token, "claim_token")\n'
    '        if hold_reason is not None:\n'
    '            _validate_safe_text(hold_reason, "hold_reason", max_len=MAX_ID_LEN)\n'
    '\n'
    '        with self.transaction(write=True) as cur:\n'
    '            cur.execute(\n'
    '                """\n'
    '                INSERT INTO task_state (\n'
    '                    board_id, tenant_id, task_id, current_manual_run_id,\n'
    '                    owner_id, status, claim_token, hold_reason\n'
    '                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)\n'
    '                """,\n'
    '                (\n'
    '                    board_id,\n'
    '                    tenant_id,\n'
    '                    task_id,\n'
    '                    current_manual_run_id,\n'
    '                    owner_id,\n'
    '                    status,\n'
    '                    claim_token,\n'
    '                    hold_reason,\n'
    '                ),\n'
    '            )\n'
    '            for pid in eligible_recipients:\n'
    '                _validate_principal_token(pid, "eligible_recipient")\n'
    '                cur.execute(\n'
    '                    """\n'
    '                    INSERT OR REPLACE INTO task_principals (\n'
    '                        board_id, tenant_id, task_id, principal_id,\n'
    '                        is_persona, is_eligible_recipient\n'
    '                    ) VALUES (?, ?, ?, ?, 0, 1)\n'
    '                    """,\n'
    '                    (board_id, tenant_id, task_id, pid),\n'
    '                )\n'
    '            for persona in personas:\n'
    '                _validate_identifier(persona, "persona")\n'
    '                cur.execute(\n'
    '                    """\n'
    '                    INSERT OR REPLACE INTO task_principals (\n'
    '                        board_id, tenant_id, task_id, principal_id,\n'
    '                        is_persona, is_eligible_recipient\n'
    '                    ) VALUES (?, ?, ?, ?, 1, 0)\n'
    '                    """,\n'
    '                    (board_id, tenant_id, task_id, persona),\n'
    '                )\n'
)


def _temp_base_dir() -> str:
    base = os.environ.get("TMPDIR") or os.environ.get("HOME")
    if not base or not os.path.isdir(base):
        raise RuntimeError(f"Expected valid TMPDIR/HOME directory, got {base!r}")
    return base


class _FailListAttemptsStore(handoff.SQLiteHandoffStore):
    """Store wrapper that injects a read error strictly in list_attempts."""

    def __init__(self, db_path: str) -> None:
        super().__init__(db_path)
        self.fail_list_attempts = False

    def list_attempts(self, handoff_id: str) -> tuple[handoff.RetryAttempt, ...]:
        if self.fail_list_attempts:
            raise sqlite3.OperationalError("simulated attempt table read failure")
        return super().list_attempts(handoff_id)


class _NarrowH1ScanRuntime:
    """Minimal narrow runtime implementing only the 5 H1-scan members (no ledger)."""

    def __init__(
        self,
        *,
        clock,
        guard,
        routes: dict[str, tuple[str, str]],
        sink,
    ) -> None:
        self._clock = clock
        self._guard = guard
        self._routes = dict(routes)
        self._sink = sink

    def read_clock(self) -> float | None:
        val = self._clock()
        return None if val is None else float(val)

    def check_dispatcher_guard(self) -> tuple[bool, str]:
        return self._guard()

    def resolve_verified_route(
        self,
        *,
        expected_assignee: str,
        board_identity: str,
        tenant: str | None,
        task_id: str,
        run_id: int,
    ) -> tuple[watchdog.VerifiedAssigneeRoute | None, str]:
        del board_identity, tenant, task_id, run_id
        spec = self._routes.get(expected_assignee)
        if spec is None:
            return (None, watchdog.ROUTE_UNAVAILABLE_DETAIL)
        return (
            watchdog.VerifiedAssigneeRoute(
                assignee_id=expected_assignee,
                route_id=spec[0],
                channel=spec[1],
                authority_verified=True,
            ),
            "ok",
        )

    @property
    def has_delivery_sink(self) -> bool:
        return self._sink is not None

    def deliver(self, request: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
        assert self._sink is not None
        return self._sink(request)


class H1SeamsOfflineTests(unittest.TestCase):
    """Offline tests for H1 plugin seams."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(dir=_temp_base_dir(), prefix="h1seams_")
        self._stores: list[handoff.SQLiteHandoffStore] = []
        self._connections: list[sqlite3.Connection] = []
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

    def _open_store(self, filename: str) -> handoff.SQLiteHandoffStore:
        store = handoff.SQLiteHandoffStore(self._path(filename))
        self._stores.append(store)
        return store

    def _open_fail_list_store(self, filename: str) -> _FailListAttemptsStore:
        store = _FailListAttemptsStore(self._path(filename))
        self._stores.append(store)
        return store

    def _open_ledger(self, filename: str) -> tuple[sqlite3.Connection, el.EpisodeLedger]:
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
            scanner_lease_seconds=300,
            initialize=True,
        )
        return conn, ledger

    def _owner_grants(self) -> frozenset[str]:
        return frozenset(
            {
                handoff.GRANT_HANDOFF_SEND,
                handoff.GRANT_REMINDER_SCAN,
                handoff.GRANT_PROGRESS_WRITE,
                handoff.GRANT_HEARTBEAT_WRITE,
            }
        )

    def _ctx(
        self,
        principal_id: str,
        *,
        grants: frozenset[str],
        board_id: str = BOARD_MAIN,
        tenant_id: str = TENANT_MAIN,
        task_id: str = TASK_1,
        manual_run_id: int = 10,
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

    def _payload(self, request_id: str, recipient_id: str) -> handoff.HandoffPayload:
        return handoff.HandoffPayload(
            request_id=request_id,
            recipient_id=recipient_id,
            report_kind="decision",
            summary=f"Synthetic handoff for {recipient_id}",
            completed="Prepared synthetic step",
            remaining="Await recipient ACK",
            next_action="Inspect and ACK",
        )

    def _query_principals(
        self,
        db_path: str,
        *,
        board_id: str = BOARD_MAIN,
        tenant_id: str = TENANT_MAIN,
        task_id: str = TASK_1,
    ) -> dict[str, tuple[int, int]]:
        with contextlib.closing(sqlite3.connect(db_path)) as conn:
            rows = conn.execute(
                """
                SELECT principal_id, is_persona, is_eligible_recipient
                FROM task_principals
                WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                ORDER BY principal_id ASC
                """,
                (board_id, tenant_id, task_id),
            ).fetchall()
        return {r[0]: (r[1], r[2]) for r in rows}

    def _query_task_state_rows(self, db_path: str) -> list[tuple[object, ...]]:
        with contextlib.closing(sqlite3.connect(db_path)) as conn:
            rows = conn.execute(
                """
                SELECT board_id, tenant_id, task_id, current_manual_run_id,
                       owner_id, status, claim_token, hold_reason,
                       progress_seq, last_progress_at,
                       last_manual_heartbeat_at, manual_heartbeat_count
                FROM task_state
                ORDER BY board_id, tenant_id, task_id
                """
            ).fetchall()
        return [tuple(r) for r in rows]

    def _query_all_principal_rows(self, db_path: str) -> list[tuple[object, ...]]:
        with contextlib.closing(sqlite3.connect(db_path)) as conn:
            rows = conn.execute(
                """
                SELECT board_id, tenant_id, task_id, principal_id,
                       is_persona, is_eligible_recipient
                FROM task_principals
                ORDER BY board_id, tenant_id, task_id, principal_id
                """
            ).fetchall()
        return [tuple(r) for r in rows]

    def _setup_due_h1_handoff(
        self, db_name: str, *, request_id: str = "req-due-1"
    ) -> tuple[
        handoff.SyntheticClock,
        handoff.SQLiteHandoffStore,
        handoff.OfflineHandoffService,
        handoff.PrincipalContext,
        handoff.HandoffResult,
        watchdog.OfflineH1Runtime,
    ]:
        clock = handoff.SyntheticClock(BASE_TS)
        store = self._open_store(db_name)
        store.seed_task(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_MAIN,
            task_id=TASK_1,
            current_manual_run_id=10,
            owner_id=OWNER_A,
            status="running",
            claim_token="claim-10",
            eligible_recipients=(RECIP_A,),
        )
        svc = handoff.OfflineHandoffService(store, clock)
        owner_ctx = self._ctx(OWNER_A, grants=self._owner_grants(), manual_run_id=10)
        h1 = svc.create_handoff(owner_ctx, self._payload(request_id, RECIP_A))
        assert h1.notification.attempt_id is not None
        svc.record_attempt_result(
            owner_ctx,
            handoff_id=h1.handoff_id,
            attempt_id=h1.notification.attempt_id,
            outcome="delivered_unacked",
            detail="initial",
        )
        clock.advance(1200)
        h1_rt = watchdog.OfflineH1Runtime(
            service=svc,
            principal_resolver=lambda: owner_ctx,
        )
        return clock, store, svc, owner_ctx, h1, h1_rt

    def _query_scan_state_rows(self, db_path: str) -> list[tuple[str, str, str, int]]:
        with contextlib.closing(sqlite3.connect(db_path)) as conn:
            rows = conn.execute(
                """
                SELECT board_id, tenant_id, task_id, last_scan_at
                FROM sender_scan_state
                ORDER BY board_id, tenant_id, task_id
                """
            ).fetchall()
        return [(r[0], r[1], r[2], r[3]) for r in rows]

    # ------------------------------------------------------------------
    # SQLiteHandoffStore.sync_task_state & seed_task unchanged
    # ------------------------------------------------------------------

    def test_seed_task_unchanged(self) -> None:
        """seed_task remains byte-identical to the baseline implementation."""
        actual_source = inspect.getsource(handoff.SQLiteHandoffStore.seed_task)
        expected_sha = hashlib.sha256(_EXPECTED_HSC_SEED_TASK_SOURCE.encode("utf-8")).hexdigest()
        actual_sha = hashlib.sha256(actual_source.encode("utf-8")).hexdigest()
        self.assertEqual(actual_sha, expected_sha)
        self.assertEqual(actual_source, _EXPECTED_HSC_SEED_TASK_SOURCE)
        self.assertEqual(
            ast.dump(ast.parse(textwrap.dedent(actual_source))),
            ast.dump(ast.parse(textwrap.dedent(_EXPECTED_HSC_SEED_TASK_SOURCE))),
        )

    def test_sync_task_state_inserts_then_upserts_same_run_preserving_progress(self) -> None:
        """Insert then same-run upsert updates only the 8 columns and preserves progress/heartbeat."""
        db_path = self._path("a1_same_run.sqlite3")
        store = self._open_store("a1_same_run.sqlite3")
        clock = handoff.SyntheticClock(BASE_TS)
        svc = handoff.OfflineHandoffService(store, clock)

        # Validation parity with seed_task (raises ValidationError before mutating).
        with self.assertRaises(handoff.ValidationError):
            store.sync_task_state("", TENANT_MAIN, TASK_1, 10, OWNER_A, "running", None, None, (RECIP_A,))
        with self.assertRaises(handoff.ValidationError):
            store.sync_task_state(BOARD_MAIN, TENANT_MAIN, TASK_1, 0, OWNER_A, "running", None, None, (RECIP_A,))
        with self.assertRaises(handoff.ValidationError):
            store.sync_task_state(BOARD_MAIN, TENANT_MAIN, TASK_1, 10, "self", "running", None, None, (RECIP_A,))
        with self.assertRaises(handoff.ValidationError):
            store.sync_task_state(BOARD_MAIN, TENANT_MAIN, TASK_1, 10, OWNER_A, "running", None, None, RECIP_A)  # type: ignore[arg-type]
        with self.assertRaises(handoff.ValidationError):
            store.sync_task_state(BOARD_MAIN, TENANT_MAIN, TASK_1, 10, OWNER_A, "running", None, None, ("persona:bad",))

        # Initial insert (positional call matching contract signature).
        store.sync_task_state(
            BOARD_MAIN,
            TENANT_MAIN,
            TASK_1,
            10,
            OWNER_A,
            "running",
            "claim-10",
            None,
            (RECIP_A,),
        )
        snap0 = store.get_task_snapshot(board_id=BOARD_MAIN, tenant_id=TENANT_MAIN, task_id=TASK_1)
        self.assertEqual(snap0.current_manual_run_id, 10)
        self.assertEqual(snap0.owner_id, OWNER_A)
        self.assertEqual(snap0.status, "running")
        self.assertEqual(snap0.claim_token, "claim-10")
        self.assertIsNone(snap0.hold_reason)
        self.assertEqual(snap0.progress_seq, 0)
        self.assertIsNone(snap0.last_progress_at)
        self.assertIsNone(snap0.last_manual_heartbeat_at)
        self.assertEqual(snap0.manual_heartbeat_count, 0)
        self.assertEqual(self._query_principals(db_path), {RECIP_A: (0, 1)})

        # Record progress and manual heartbeat on run 10.
        ctx = self._ctx(OWNER_A, grants=self._owner_grants(), manual_run_id=10)
        t_prog = clock.advance(120)
        prog = svc.record_progress(ctx, evidence="step-one-complete")
        self.assertTrue(prog.advanced)
        self.assertEqual(prog.progress_seq, 1)

        t_hb = clock.advance(60)
        insp = svc.inspect_task_for_heartbeat(ctx, summary="verified active work")
        hb = svc.record_manual_heartbeat(ctx, inspection=insp, note="still working")
        self.assertTrue(hb.recorded)
        self.assertEqual(hb.heartbeat_count, 1)

        # Upsert on SAME run updates only the 8 columns; preserves progress and heartbeat fields.
        store.sync_task_state(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_MAIN,
            task_id=TASK_1,
            current_manual_run_id=10,
            owner_id=OWNER_A,
            status="in_progress",
            claim_token="claim-10-refreshed",
            hold_reason="waiting-approval",
            h1_recipients=(RECIP_A, RECIP_B),
        )
        snap1 = store.get_task_snapshot(board_id=BOARD_MAIN, tenant_id=TENANT_MAIN, task_id=TASK_1)
        self.assertEqual(snap1.current_manual_run_id, 10)
        self.assertEqual(snap1.owner_id, OWNER_A)
        self.assertEqual(snap1.status, "in_progress")
        self.assertEqual(snap1.claim_token, "claim-10-refreshed")
        self.assertEqual(snap1.hold_reason, "waiting-approval")
        self.assertEqual(snap1.progress_seq, 1)
        self.assertEqual(snap1.last_progress_at, t_prog)
        self.assertEqual(snap1.last_manual_heartbeat_at, t_hb)
        self.assertEqual(snap1.manual_heartbeat_count, 1)
        self.assertEqual(self._query_principals(db_path), {RECIP_A: (0, 1), RECIP_B: (0, 1)})

    def test_sync_task_state_run_change_resets_per_run_fields_keeps_seq_monotonic(self) -> None:
        """Run change resets last_progress_at/last_manual_heartbeat_at/manual_heartbeat_count; progress_seq never decreases."""
        store = self._open_store("a1_run_change.sqlite3")
        clock = handoff.SyntheticClock(BASE_TS)
        svc = handoff.OfflineHandoffService(store, clock)

        store.sync_task_state(
            BOARD_MAIN, TENANT_MAIN, TASK_1, 10, OWNER_A, "running", "claim-10", None, (RECIP_A,)
        )
        ctx_run10 = self._ctx(OWNER_A, grants=self._owner_grants(), manual_run_id=10)
        svc.record_progress(ctx_run10, evidence="run10-step-1")
        clock.advance(30)
        svc.record_progress(ctx_run10, evidence="run10-step-2")
        clock.advance(30)
        insp1 = svc.inspect_task_for_heartbeat(ctx_run10, summary="hb-1")
        svc.record_manual_heartbeat(ctx_run10, inspection=insp1, note="alive-1")
        clock.advance(30)
        insp2 = svc.inspect_task_for_heartbeat(ctx_run10, summary="hb-2")
        svc.record_manual_heartbeat(ctx_run10, inspection=insp2, note="alive-2")

        created_r10 = svc.create_handoff(ctx_run10, self._payload("req-r10", RECIP_A))
        assert created_r10.notification.attempt_id is not None
        svc.record_attempt_result(
            ctx_run10,
            handoff_id=created_r10.handoff_id,
            attempt_id=created_r10.notification.attempt_id,
            outcome="delivered_unacked",
            detail="sent",
        )

        before = store.get_task_snapshot(board_id=BOARD_MAIN, tenant_id=TENANT_MAIN, task_id=TASK_1)
        self.assertEqual(before.progress_seq, 2)
        self.assertIsNotNone(before.last_progress_at)
        self.assertIsNotNone(before.last_manual_heartbeat_at)
        self.assertEqual(before.manual_heartbeat_count, 2)

        # Switch to run 11.
        store.sync_task_state(
            BOARD_MAIN, TENANT_MAIN, TASK_1, 11, OWNER_A, "running", "claim-11", None, (RECIP_A,)
        )
        after = store.get_task_snapshot(board_id=BOARD_MAIN, tenant_id=TENANT_MAIN, task_id=TASK_1)
        self.assertEqual(after.current_manual_run_id, 11)
        self.assertIsNone(after.last_progress_at)
        self.assertIsNone(after.last_manual_heartbeat_at)
        self.assertEqual(after.manual_heartbeat_count, 0)
        self.assertEqual(after.progress_seq, 2)

        # New run progress increments monotonically from 2 -> 3; heartbeat restarts at 1.
        ctx_run11 = self._ctx(OWNER_A, grants=self._owner_grants(), manual_run_id=11)
        t_new_prog = clock.advance(60)
        prog_new = svc.record_progress(ctx_run11, evidence="run11-step-1")
        self.assertEqual(prog_new.progress_seq, 3)
        self.assertEqual(prog_new.last_progress_at, t_new_prog)

        t_new_hb = clock.advance(30)
        insp_new = svc.inspect_task_for_heartbeat(ctx_run11, summary="run11-hb")
        hb_new = svc.record_manual_heartbeat(ctx_run11, inspection=insp_new, note="alive-r11")
        self.assertEqual(hb_new.heartbeat_count, 1)
        self.assertEqual(hb_new.recorded_at, t_new_hb)
        self.assertEqual(hb_new.progress_seq, 3)

        # Old run context fails with StaleRunError.
        with self.assertRaises(handoff.StaleRunError):
            svc.scan_reminders(ctx_run10)

    def test_sync_task_state_replaces_principals_atomically(self) -> None:
        """Replaces non-persona principals atomically (persona untouched), idempotent, single-transaction."""
        db_path = self._path("a1_principals.sqlite3")
        store = self._open_store("a1_principals.sqlite3")
        clock = handoff.SyntheticClock(BASE_TS)
        svc = handoff.OfflineHandoffService(store, clock)

        # Start with seed_task so a persona row exists alongside eligible recipients.
        store.seed_task(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_MAIN,
            task_id=TASK_1,
            current_manual_run_id=10,
            owner_id=OWNER_A,
            status="running",
            claim_token="claim-10",
            hold_reason=None,
            eligible_recipients=(RECIP_A, RECIP_B),
            personas=(PERSONA_1,),
        )
        owner_ctx = self._ctx(OWNER_A, grants=self._owner_grants(), manual_run_id=10)
        h_a = svc.create_handoff(owner_ctx, self._payload("req-a", RECIP_A))
        h_b = svc.create_handoff(owner_ctx, self._payload("req-b", RECIP_B))
        assert h_a.notification.attempt_id is not None
        assert h_b.notification.attempt_id is not None
        svc.record_attempt_result(
            owner_ctx,
            handoff_id=h_a.handoff_id,
            attempt_id=h_a.notification.attempt_id,
            outcome="delivered_unacked",
            detail="initial",
        )
        svc.record_attempt_result(
            owner_ctx,
            handoff_id=h_b.handoff_id,
            attempt_id=h_b.notification.attempt_id,
            outcome="delivered_unacked",
            detail="initial",
        )

        # Replace recipients: remove RECIP_A, keep RECIP_B, add RECIP_C; persona untouched.
        store.sync_task_state(
            BOARD_MAIN,
            TENANT_MAIN,
            TASK_1,
            10,
            OWNER_A,
            "running",
            "claim-10",
            None,
            (RECIP_B, RECIP_C),
        )
        self.assertEqual(
            self._query_principals(db_path),
            {
                PERSONA_1: (1, 0),
                RECIP_B: (0, 1),
                RECIP_C: (0, 1),
            },
        )

        # Admission observes removed RECIP_A as recipient_ineligible and kept RECIP_B admitted.
        clock.advance(1200)
        scan = svc.scan_reminders(owner_ctx)
        self.assertTrue(scan.scanned)
        self.assertFalse(scan.decisions[h_a.handoff_id].admitted)
        self.assertEqual(scan.decisions[h_a.handoff_id].reason, "recipient_ineligible")
        self.assertTrue(scan.decisions[h_b.handoff_id].admitted)
        self.assertEqual(scan.decisions[h_b.handoff_id].reason, "reminder_admitted")

        # Newly added RECIP_C is admitted.
        h_c = svc.create_handoff(owner_ctx, self._payload("req-c", RECIP_C))
        self.assertTrue(h_c.persisted)
        self.assertTrue(h_c.notification.admitted)
        self.assertEqual(h_c.notification.reason, "immediate_admitted")

        # Idempotence: unchanged second call changes ZERO rows.
        changes_before = store._conn.total_changes
        store.sync_task_state(
            BOARD_MAIN,
            TENANT_MAIN,
            TASK_1,
            10,
            OWNER_A,
            "running",
            "claim-10",
            None,
            (RECIP_B, RECIP_C),
        )
        self.assertEqual(store._conn.total_changes, changes_before)

        # One-transaction atomicity: injected failure during task_principals update
        # rolls back BOTH the task_state change and the task_principals change.
        with store._lock:
            store._conn.execute(
                """
                CREATE TEMP TRIGGER _fail_principals_insert
                BEFORE INSERT ON task_principals
                BEGIN
                    SELECT RAISE(ABORT, 'injected_after_task_state_upsert');
                END
                """
            )
        try:
            with self.assertRaises(sqlite3.DatabaseError):
                store.sync_task_state(
                    BOARD_MAIN,
                    TENANT_MAIN,
                    TASK_1,
                    12,
                    OWNER_B,
                    "in_progress",
                    "claim-12",
                    "temp-hold",
                    (RECIP_A,),
                )
        finally:
            with store._lock:
                store._conn.execute("DROP TRIGGER IF EXISTS _fail_principals_insert")

        # Neither task_state nor task_principals changed.
        snap_after_abort = store.get_task_snapshot(
            board_id=BOARD_MAIN, tenant_id=TENANT_MAIN, task_id=TASK_1
        )
        self.assertEqual(snap_after_abort.current_manual_run_id, 10)
        self.assertEqual(snap_after_abort.owner_id, OWNER_A)
        self.assertEqual(snap_after_abort.status, "running")
        self.assertEqual(snap_after_abort.claim_token, "claim-10")
        self.assertIsNone(snap_after_abort.hold_reason)
        self.assertEqual(
            self._query_principals(db_path),
            {
                PERSONA_1: (1, 0),
                RECIP_B: (0, 1),
                RECIP_C: (0, 1),
            },
        )

    def test_sync_task_state_owner_change_yields_owner_mismatch_for_old_owner(self) -> None:
        """Owner change via sync_task_state yields owner_mismatch at admission for old owner's handoff."""
        store = self._open_store("a1_owner_change.sqlite3")
        clock = handoff.SyntheticClock(BASE_TS)
        svc = handoff.OfflineHandoffService(store, clock)

        store.sync_task_state(
            BOARD_MAIN, TENANT_MAIN, TASK_1, 10, OWNER_A, "running", "claim-10", None, (RECIP_A,)
        )
        old_ctx = self._ctx(OWNER_A, grants=self._owner_grants(), manual_run_id=10)
        created = svc.create_handoff(old_ctx, self._payload("req-owner-a", RECIP_A))
        assert created.notification.attempt_id is not None
        svc.record_attempt_result(
            old_ctx,
            handoff_id=created.handoff_id,
            attempt_id=created.notification.attempt_id,
            outcome="delivered_unacked",
            detail="initial",
        )

        # Transfer ownership to OWNER_B via sync_task_state.
        store.sync_task_state(
            BOARD_MAIN, TENANT_MAIN, TASK_1, 10, OWNER_B, "running", "claim-10b", None, (RECIP_A,)
        )
        now = clock.advance(1200)

        # Direct admission against updated task_state yields owner_mismatch.
        with store.transaction(write=False) as cur:
            task_row = svc._load_task_row(
                cur, board_id=BOARD_MAIN, tenant_id=TENANT_MAIN, task_id=TASK_1
            )
            history = svc._replay_in_cursor(
                cur, board_id=BOARD_MAIN, tenant_id=TENANT_MAIN, task_id=TASK_1
            )
            decision_old = svc._admit_attempt_in_cursor(
                cur,
                task_row=task_row,
                handoff=history[created.handoff_id],
                ctx_principal_id=OWNER_A,
                ctx_run_id=10,
                now=now,
            )
            decision_new = svc._admit_attempt_in_cursor(
                cur,
                task_row=task_row,
                handoff=history[created.handoff_id],
                ctx_principal_id=OWNER_B,
                ctx_run_id=10,
                now=now,
            )
        self.assertFalse(decision_old.admitted)
        self.assertEqual(decision_old.reason, "owner_mismatch")
        self.assertFalse(decision_new.admitted)
        self.assertEqual(decision_new.reason, "owner_mismatch")

        # High-level scan/admit for old owner fails closed; new owner does not admit old owner's handoff.
        with self.assertRaises(handoff.AuthorizationError):
            svc.admit_reminder(old_ctx, created.handoff_id)
        with self.assertRaises(handoff.AuthorizationError):
            svc.scan_reminders(old_ctx)

        new_ctx = self._ctx(OWNER_B, grants=self._owner_grants(), manual_run_id=10)
        new_scan = svc.scan_reminders(new_ctx)
        self.assertTrue(new_scan.scanned)
        self.assertEqual(new_scan.admitted, ())
        self.assertNotIn(created.handoff_id, new_scan.decisions)

    # ------------------------------------------------------------------
    # OfflineHandoffService(..., reminder_recipient=...)
    # ------------------------------------------------------------------

    def test_reminder_recipient_filter_admits_only_own_handoffs(self) -> None:
        """reminder_recipient filters scan_reminders to own handoffs and skips sender_scan_state."""
        db_path = self._path("a2_filter.sqlite3")
        store = self._open_store("a2_filter.sqlite3")
        clock = handoff.SyntheticClock(BASE_TS)
        store.seed_task(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_MAIN,
            task_id=TASK_1,
            current_manual_run_id=10,
            owner_id=OWNER_A,
            status="running",
            claim_token="claim-10",
            eligible_recipients=(RECIP_A, RECIP_B),
            personas=(PERSONA_1,),
        )

        # Create two handoffs on the same task to two different recipients.
        sender_svc = handoff.OfflineHandoffService(store, clock)
        owner_ctx = self._ctx(OWNER_A, grants=self._owner_grants(), manual_run_id=10)
        h_a = sender_svc.create_handoff(owner_ctx, self._payload("req-rec-a", RECIP_A))
        h_b = sender_svc.create_handoff(owner_ctx, self._payload("req-rec-b", RECIP_B))
        assert h_a.notification.attempt_id is not None
        assert h_b.notification.attempt_id is not None
        sender_svc.record_attempt_result(
            owner_ctx,
            handoff_id=h_a.handoff_id,
            attempt_id=h_a.notification.attempt_id,
            outcome="delivered_unacked",
            detail="initial",
        )
        sender_svc.record_attempt_result(
            owner_ctx,
            handoff_id=h_b.handoff_id,
            attempt_id=h_b.notification.attempt_id,
            outcome="delivered_unacked",
            detail="initial",
        )

        svc_a = handoff.OfflineHandoffService(store, clock, reminder_recipient=RECIP_A)
        svc_b = handoff.OfflineHandoffService(store, clock, reminder_recipient=RECIP_B)
        scan_ctx = self._ctx(
            OWNER_A, grants=frozenset({handoff.GRANT_REMINDER_SCAN}), manual_run_id=10
        )

        # Advance past 900s cooldown.
        clock.advance(1200)

        # Recipient A's instance admits ONLY H_A and creates NO sender_scan_state row.
        res_a = svc_a.scan_reminders(scan_ctx)
        self.assertTrue(res_a.scanned)
        self.assertIsNone(res_a.skipped_reason)
        self.assertEqual(set(res_a.decisions.keys()), {h_a.handoff_id})
        self.assertEqual(len(res_a.admitted), 1)
        dec_a = res_a.decisions[h_a.handoff_id]
        self.assertTrue(dec_a.eligible)
        self.assertTrue(dec_a.admitted)
        self.assertEqual(dec_a.reason, "reminder_admitted")
        self.assertEqual(dec_a.attempt_number, 2)
        self.assertEqual(dec_a.attempt_kind, "reminder")
        self.assertEqual(len(store.list_attempts(h_b.handoff_id)), 1)
        self.assertEqual(self._query_scan_state_rows(db_path), [])

        # Recipient B's instance runs at the EXACT same timestamp (not starved by sender_scan_state).
        res_b = svc_b.scan_reminders(scan_ctx)
        self.assertTrue(res_b.scanned)
        self.assertIsNone(res_b.skipped_reason)
        self.assertEqual(set(res_b.decisions.keys()), {h_b.handoff_id})
        self.assertEqual(len(res_b.admitted), 1)
        dec_b = res_b.decisions[h_b.handoff_id]
        self.assertTrue(dec_b.eligible)
        self.assertTrue(dec_b.admitted)
        self.assertEqual(dec_b.reason, "reminder_admitted")
        self.assertEqual(dec_b.attempt_number, 2)
        self.assertEqual(dec_b.attempt_kind, "reminder")
        self.assertEqual(self._query_scan_state_rows(db_path), [])

        # Admission reasons for the admitted recipient match default mode: in_flight -> cooldown -> reminder_admitted -> attempt_cap.
        res_a_inflight = svc_a.scan_reminders(scan_ctx)
        self.assertEqual(res_a_inflight.decisions[h_a.handoff_id].reason, "in_flight")

        assert dec_a.attempt_id is not None
        svc_a.record_attempt_result(
            scan_ctx,
            handoff_id=h_a.handoff_id,
            attempt_id=dec_a.attempt_id,
            outcome="delivered_unacked",
            detail="rem-2",
        )
        res_a_cool = svc_a.scan_reminders(scan_ctx)
        self.assertEqual(res_a_cool.decisions[h_a.handoff_id].reason, "cooldown")

        clock.advance(900)
        res_a_3 = svc_a.scan_reminders(scan_ctx)
        dec_a_3 = res_a_3.decisions[h_a.handoff_id]
        self.assertTrue(dec_a_3.admitted)
        self.assertEqual(dec_a_3.reason, "reminder_admitted")
        self.assertEqual(dec_a_3.attempt_number, 3)
        assert dec_a_3.attempt_id is not None
        svc_a.record_attempt_result(
            scan_ctx,
            handoff_id=h_a.handoff_id,
            attempt_id=dec_a_3.attempt_id,
            outcome="delivered_unacked",
            detail="rem-3",
        )
        res_a_cap = svc_a.scan_reminders(scan_ctx)
        self.assertEqual(res_a_cap.decisions[h_a.handoff_id].reason, "attempt_cap")
        self.assertEqual(self._query_scan_state_rows(db_path), [])

        # Ownership, stale-run, and persona checks at top of scan_reminders stay enforced.
        with self.assertRaises(handoff.AuthorizationError):
            svc_a.scan_reminders(
                self._ctx(OWNER_B, grants=frozenset({handoff.GRANT_REMINDER_SCAN}), manual_run_id=10)
            )
        with self.assertRaises(handoff.StaleRunError):
            svc_a.scan_reminders(
                self._ctx(OWNER_A, grants=frozenset({handoff.GRANT_REMINDER_SCAN}), manual_run_id=9)
            )
        with self.assertRaises(handoff.ValidationError):
            svc_a.scan_reminders(
                self._ctx(PERSONA_1, grants=frozenset({handoff.GRANT_REMINDER_SCAN}), manual_run_id=10)
            )

        # Pre-existing sender_scan_state row is neither read nor modified by reminder_recipient mode.
        s1_scan_t = clock.now()
        s1_res = sender_svc.scan_reminders(scan_ctx)
        self.assertTrue(s1_res.scanned)
        expected_scan_rows = [(BOARD_MAIN, TENANT_MAIN, TASK_1, s1_scan_t)]
        self.assertEqual(self._query_scan_state_rows(db_path), expected_scan_rows)

        clock.advance(10)  # Well inside 600s default scan interval.
        res_b_after = svc_b.scan_reminders(scan_ctx)
        self.assertTrue(res_b_after.scanned)
        self.assertIsNone(res_b_after.skipped_reason)
        self.assertEqual(self._query_scan_state_rows(db_path), expected_scan_rows)

    def test_reminder_recipient_none_is_s1_behaviour(self) -> None:
        """reminder_recipient=None produces byte-identical results and sender_scan_state rows as omitted."""
        db_omitted = self._path("a2_omitted.sqlite3")
        db_none = self._path("a2_none.sqlite3")
        store1 = self._open_store("a2_omitted.sqlite3")
        store2 = self._open_store("a2_none.sqlite3")
        clock1 = handoff.SyntheticClock(BASE_TS)
        clock2 = handoff.SyntheticClock(BASE_TS)

        for st in (store1, store2):
            st.seed_task(
                board_id=BOARD_MAIN,
                tenant_id=TENANT_MAIN,
                task_id=TASK_1,
                current_manual_run_id=10,
                owner_id=OWNER_A,
                status="running",
                claim_token="claim-10",
                eligible_recipients=(RECIP_A, RECIP_B),
            )

        svc1 = handoff.OfflineHandoffService(store1, clock1)
        svc2 = handoff.OfflineHandoffService(store2, clock2, reminder_recipient=None)
        owner_ctx = self._ctx(OWNER_A, grants=self._owner_grants(), manual_run_id=10)

        for svc in (svc1, svc2):
            for req_id, recip in (("req-1", RECIP_A), ("req-2", RECIP_B)):
                res = svc.create_handoff(owner_ctx, self._payload(req_id, recip))
                assert res.notification.attempt_id is not None
                svc.record_attempt_result(
                    owner_ctx,
                    handoff_id=res.handoff_id,
                    attempt_id=res.notification.attempt_id,
                    outcome="delivered_unacked",
                    detail="initial",
                )

        # Tick 1 (+1200s): both handoffs admitted, sender_scan_state written.
        clock1.advance(1200)
        clock2.advance(1200)
        r1 = svc1.scan_reminders(owner_ctx)
        r2 = svc2.scan_reminders(owner_ctx)
        self.assertEqual(r1, r2)
        self.assertEqual(self._query_scan_state_rows(db_omitted), self._query_scan_state_rows(db_none))
        self.assertEqual(len(self._query_scan_state_rows(db_none)), 1)

        # Tick 2 (+100s): skipped due to scan_interval in both.
        clock1.advance(100)
        clock2.advance(100)
        r1_skip = svc1.scan_reminders(owner_ctx)
        r2_skip = svc2.scan_reminders(owner_ctx)
        self.assertEqual(r1_skip, r2_skip)
        self.assertFalse(r2_skip.scanned)
        self.assertEqual(r2_skip.skipped_reason, "scan_interval")
        self.assertEqual(self._query_scan_state_rows(db_omitted), self._query_scan_state_rows(db_none))

        # Resolve attempt 2 on both, advance +500s (total +600s since tick 1 -> scanned, cooldown).
        for svc, scan_r in ((svc1, r1), (svc2, r2)):
            for hid, dec in scan_r.decisions.items():
                assert dec.attempt_id is not None
                svc.record_attempt_result(
                    owner_ctx,
                    handoff_id=hid,
                    attempt_id=dec.attempt_id,
                    outcome="delivered_unacked",
                    detail="rem-2",
                )
        clock1.advance(500)
        clock2.advance(500)
        r1_cool = svc1.scan_reminders(owner_ctx)
        r2_cool = svc2.scan_reminders(owner_ctx)
        self.assertEqual(r1_cool, r2_cool)
        self.assertEqual(self._query_scan_state_rows(db_omitted), self._query_scan_state_rows(db_none))

    # ------------------------------------------------------------------
    # Prior-attempt unreadable vs unknown guard label
    # ------------------------------------------------------------------

    def test_prior_attempt_read_error_is_labelled_and_not_sent(self) -> None:
        """list_attempts exception records prior_attempt_status_unreadable; real unknown keeps prior_attempt_unknown."""
        approved = (cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),)
        waiting_snap = cp.CardSnapshot(
            board_identity=BOARD_MAIN,
            tenant=TENANT_MAIN,
            task=cp.TaskRow(
                id=TASK_1,
                status="running",
                assignee=OWNER_A,
                tenant=TENANT_MAIN,
                current_run_id=10,
                claim_lock=f"manual:{OWNER_A}",
                worker_pid=None,
                scheduled_until=None,
                goal_mode=False,
                workflow_template_id=None,
                claim_expires_at=None,
                source=None,
            ),
            runs=(
                cp.RunRow(
                    id=10,
                    task_id=TASK_1,
                    status="running",
                    profile=OWNER_A,
                    claim_lock=f"manual:{OWNER_A}",
                    started_at=BASE_TS,
                    ended_at=None,
                    outcome=None,
                    worker_pid=None,
                    started_at_ns=None,
                    source=None,
                ),
            ),
            comments=(
                cp.CommentRow(
                    id=1,
                    task_id=TASK_1,
                    author=OWNER_A,
                    body="[manual-wait run=10 approval] waiting on handoff",
                    created_at=BASE_TS + 1,
                    created_at_ns=None,
                ),
            ),
            unsatisfied_parents=(),
            board_archived=False,
        )

        # Subcase 1: list_attempts raises -> detail must be prior_attempt_status_unreadable, no send.
        clock_err = handoff.SyntheticClock(BASE_TS)
        store_err = self._open_fail_list_store("a3_read_err.sqlite3")
        store_err.seed_task(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_MAIN,
            task_id=TASK_1,
            current_manual_run_id=10,
            owner_id=OWNER_A,
            status="running",
            claim_token="claim-10",
            eligible_recipients=(RECIP_A,),
        )
        svc_err = handoff.OfflineHandoffService(store_err, clock_err)
        owner_ctx = self._ctx(OWNER_A, grants=self._owner_grants(), manual_run_id=10)
        h_err = svc_err.create_handoff(owner_ctx, self._payload("req-a3-err", RECIP_A))
        assert h_err.notification.attempt_id is not None
        svc_err.record_attempt_result(
            owner_ctx,
            handoff_id=h_err.handoff_id,
            attempt_id=h_err.notification.attempt_id,
            outcome="delivered_unacked",
            detail="initial_ok",
        )

        deliveries_err: list[watchdog.DeliveryRequest] = []
        _, ledger_err = self._open_ledger("a3_read_err_ledger.sqlite3")
        h1_rt_err = watchdog.OfflineH1Runtime(
            service=svc_err,
            principal_resolver=lambda: owner_ctx,
        )
        scan_rt_err = watchdog.OfflineScanRuntime(
            ledger=ledger_err,
            shard_id=BOARD_MAIN,
            scanner_id="syn-scanner-a3-err",
            approved_scopes=approved,
            clock=clock_err.now,
            snapshot_provider=lambda: (waiting_snap,),
            snapshot_revalidator=lambda b, t, tid: waiting_snap,
            route_resolver=lambda a, b, t, tid, rid: watchdog.VerifiedAssigneeRoute(
                assignee_id=a, route_id="route-a", channel="syn-chan", authority_verified=True
            ),
            delivery_sink=lambda req: deliveries_err.append(req)
            or watchdog.DeliveryOutcome(status="accepted", receipt_id="rcpt", send_nonce=req.send_nonce),
            dispatcher_guard=lambda: (True, "ok"),
        )
        coord_err = watchdog.H1Coordinator(offline_runtime=h1_rt_err, scan_runtime=scan_rt_err)

        clock_err.advance(1200)
        store_err.fail_list_attempts = True
        res_err = coord_err.scan_once(respect_cadence=False)
        store_err.fail_list_attempts = False

        self.assertTrue(res_err["ok"], res_err)
        self.assertEqual(len(deliveries_err), 0)
        dec_err = res_err["decisions"][h_err.handoff_id]
        self.assertEqual(dec_err["delivery_status"], "unresolved_unknown")
        self.assertIs(dec_err["delivered"], False)
        self.assertEqual(dec_err["attempt_outcome"], "unknown")
        self.assertEqual(dec_err["attempt_detail"], "prior_attempt_status_unreadable")
        attempts_err = store_err.list_attempts(h_err.handoff_id)
        self.assertEqual(attempts_err[-1].status, "unknown")
        self.assertEqual(attempts_err[-1].outcome_detail, "prior_attempt_status_unreadable")

        # Subcase 2: real prior unknown keeps prior_attempt_unknown, no send.
        clock_unk = handoff.SyntheticClock(BASE_TS)
        store_unk = self._open_store("a3_real_unk.sqlite3")
        store_unk.seed_task(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_MAIN,
            task_id=TASK_1,
            current_manual_run_id=10,
            owner_id=OWNER_A,
            status="running",
            claim_token="claim-10",
            eligible_recipients=(RECIP_A,),
        )
        svc_unk = handoff.OfflineHandoffService(store_unk, clock_unk)
        h_unk = svc_unk.create_handoff(owner_ctx, self._payload("req-a3-unk", RECIP_A))
        assert h_unk.notification.attempt_id is not None
        svc_unk.record_attempt_result(
            owner_ctx,
            handoff_id=h_unk.handoff_id,
            attempt_id=h_unk.notification.attempt_id,
            outcome="unknown",
            detail="initial_timeout",
        )

        deliveries_unk: list[watchdog.DeliveryRequest] = []
        _, ledger_unk = self._open_ledger("a3_real_unk_ledger.sqlite3")
        h1_rt_unk = watchdog.OfflineH1Runtime(
            service=svc_unk,
            principal_resolver=lambda: owner_ctx,
        )
        scan_rt_unk = watchdog.OfflineScanRuntime(
            ledger=ledger_unk,
            shard_id=BOARD_MAIN,
            scanner_id="syn-scanner-a3-unk",
            approved_scopes=approved,
            clock=clock_unk.now,
            snapshot_provider=lambda: (waiting_snap,),
            snapshot_revalidator=lambda b, t, tid: waiting_snap,
            route_resolver=lambda a, b, t, tid, rid: watchdog.VerifiedAssigneeRoute(
                assignee_id=a, route_id="route-a", channel="syn-chan", authority_verified=True
            ),
            delivery_sink=lambda req: deliveries_unk.append(req)
            or watchdog.DeliveryOutcome(status="accepted", receipt_id="rcpt", send_nonce=req.send_nonce),
            dispatcher_guard=lambda: (True, "ok"),
        )
        coord_unk = watchdog.H1Coordinator(offline_runtime=h1_rt_unk, scan_runtime=scan_rt_unk)

        clock_unk.advance(1200)
        res_unk = coord_unk.scan_once(respect_cadence=False)

        self.assertTrue(res_unk["ok"], res_unk)
        self.assertEqual(len(deliveries_unk), 0)
        dec_unk = res_unk["decisions"][h_unk.handoff_id]
        self.assertEqual(dec_unk["delivery_status"], "unresolved_unknown")
        self.assertIs(dec_unk["delivered"], False)
        self.assertEqual(dec_unk["attempt_outcome"], "unknown")
        self.assertEqual(dec_unk["attempt_detail"], "prior_attempt_unknown")
        attempts_unk = store_unk.list_attempts(h_unk.handoff_id)
        self.assertEqual(attempts_unk[-1].status, "unknown")
        self.assertEqual(attempts_unk[-1].outcome_detail, "prior_attempt_unknown")

    # ------------------------------------------------------------------
    # H1Coordinator.scan_h1_once without ledger or runner.lock
    # ------------------------------------------------------------------

    def test_h1_only_scan_without_ledger_or_runner_lock(self) -> None:
        """scan_h1_once delivers due H1 through narrow runtime with no ledger or runner.lock."""
        # No EpisodeLedger and no OfflineScanRuntime are constructed anywhere in this test.
        clock = handoff.SyntheticClock(BASE_TS)
        store = self._open_store("a4_h1_only.sqlite3")
        store.seed_task(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_MAIN,
            task_id=TASK_1,
            current_manual_run_id=10,
            owner_id=OWNER_A,
            status="running",
            claim_token="claim-10",
            eligible_recipients=(RECIP_A,),
        )
        svc = handoff.OfflineHandoffService(store, clock)
        owner_ctx = self._ctx(OWNER_A, grants=self._owner_grants(), manual_run_id=10)
        h1 = svc.create_handoff(owner_ctx, self._payload("req-a4-1", RECIP_A))
        assert h1.notification.attempt_id is not None
        svc.record_attempt_result(
            owner_ctx,
            handoff_id=h1.handoff_id,
            attempt_id=h1.notification.attempt_id,
            outcome="delivered_unacked",
            detail="initial",
        )

        deliveries: list[watchdog.DeliveryRequest] = []
        guard_state = [True, "ok"]

        def _sink(req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
            deliveries.append(req)
            return watchdog.DeliveryOutcome(
                status="accepted",
                receipt_id=f"rcpt-{len(deliveries)}",
                send_nonce=req.send_nonce,
                reason="syn_accepted",
                live_receipt=False,
            )

        narrow_rt = _NarrowH1ScanRuntime(
            clock=clock.now,
            guard=lambda: (bool(guard_state[0]), str(guard_state[1])),
            routes={RECIP_A: ("route-syn-a", "syn-chan")},
            sink=_sink,
        )

        # Default constructor checks remain unchanged: narrow runtime rejected by H1Coordinator(scan_runtime=...)
        # and ledger=None rejected by OfflineScanRuntime.
        with self.assertRaises(TypeError):
            watchdog.H1Coordinator(scan_runtime=narrow_rt)  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            watchdog.OfflineScanRuntime(
                ledger=None,  # type: ignore[arg-type]
                shard_id=BOARD_MAIN,
                scanner_id="syn-scanner",
                approved_scopes=(cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),),
                clock=clock.now,
                snapshot_provider=lambda: (),
            )

        # Coordinator constructed with scan_runtime=None (no ledger anywhere).
        coord = watchdog.H1Coordinator(offline_runtime=None, scan_runtime=None)
        h1_rt = watchdog.OfflineH1Runtime(
            service=svc,
            principal_resolver=lambda: owner_ctx,
        )

        # 1. Due H1 delivered once through narrow runtime (h1_runtime_provider).
        clock.advance(1200)
        res1 = coord.scan_h1_once(narrow_rt, h1_runtime_provider=lambda: (h1_rt,))
        self.assertTrue(res1["ok"], res1)
        self.assertTrue(res1["scanned"])
        self.assertIsNone(res1["skipped_reason"])
        self.assertEqual(len(deliveries), 1)
        self.assertEqual(deliveries[0].kind, "h1_reminder")
        self.assertEqual(deliveries[0].recipient_id, RECIP_A)
        dec1 = res1["decisions"][h1.handoff_id]
        self.assertIs(dec1["delivered"], True)
        self.assertEqual(dec1["delivery_status"], "delivered_unacked")
        self.assertEqual(dec1["attempt_outcome"], "delivered_unacked")

        # Confirm zero ledger.db and zero runner.lock files in isolated temp dir.
        created_names = {p.name for p in Path(self._tmp.name).rglob("*")}
        self.assertNotIn("runner.lock", created_names)
        self.assertNotIn("ledger.db", created_names)

        # 2. Guard refusal -> no delivery, no attempt consumed.
        clock.advance(1200)
        attempts_before_guard = store.list_attempts(h1.handoff_id)
        guard_state[0] = False
        guard_state[1] = "dispatcher_active"
        res_guard = coord.scan_h1_once(narrow_rt, h1_runtime_provider=lambda: (h1_rt,))
        self.assertTrue(res_guard["ok"], res_guard)
        self.assertFalse(res_guard["scanned"])
        self.assertEqual(res_guard["skipped_reason"], "dispatcher_active")
        self.assertEqual(len(deliveries), 1)
        self.assertEqual(store.list_attempts(h1.handoff_id), attempts_before_guard)

        # 3. Concurrent call while scan_h1_once holds _scan_lock -> scan_in_progress, no extra delivery.
        guard_state[0] = True
        guard_state[1] = "ok"
        entered_deliver = threading.Event()
        release_deliver = threading.Event()

        def _blocking_sink(req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
            deliveries.append(req)
            entered_deliver.set()
            release_deliver.wait(timeout=5.0)
            return watchdog.DeliveryOutcome(
                status="accepted",
                receipt_id=f"rcpt-{len(deliveries)}",
                send_nonce=req.send_nonce,
                reason="syn_accepted_concurrent",
                live_receipt=False,
            )

        blocking_rt = _NarrowH1ScanRuntime(
            clock=clock.now,
            guard=lambda: (True, "ok"),
            routes={RECIP_A: ("route-syn-a", "syn-chan")},
            sink=_blocking_sink,
        )

        t1_out: list[dict[str, object]] = []

        def _run_first() -> None:
            t1_out.append(coord.scan_h1_once(blocking_rt, h1_runtime_provider=lambda: (h1_rt,)))

        t1 = threading.Thread(target=_run_first)
        t1.start()
        self.assertTrue(entered_deliver.wait(timeout=5.0), "first scan_h1_once did not reach deliver()")
        try:
            res_concurrent = coord.scan_h1_once(
                blocking_rt, h1_runtime_provider=lambda: (h1_rt,)
            )
            self.assertTrue(res_concurrent["ok"], res_concurrent)
            self.assertFalse(res_concurrent["scanned"])
            self.assertEqual(res_concurrent["skipped_reason"], "scan_in_progress")
            self.assertEqual(len(deliveries), 2)
        finally:
            release_deliver.set()
            t1.join(timeout=5.0)
            self.assertFalse(t1.is_alive())

        self.assertEqual(len(t1_out), 1)
        self.assertTrue(t1_out[0]["ok"], t1_out[0])
        self.assertTrue(t1_out[0]["scanned"])
        self.assertEqual(len(deliveries), 2)

        # 4. Stopped coordinator -> scanner_stopped, no delivery.
        stop_res = coord.shutdown()
        self.assertTrue(stop_res["stopped"])
        res_stopped = coord.scan_h1_once(narrow_rt, h1_runtime_provider=lambda: (h1_rt,))
        self.assertFalse(res_stopped["ok"])
        self.assertFalse(res_stopped["scanned"])
        self.assertEqual(res_stopped["code"], "scanner_stopped")
        self.assertEqual(len(deliveries), 2)

    # ------------------------------------------------------------------
    # Regression detectors for narrow H1 scan and task-state sync
    # ------------------------------------------------------------------

    def test_scan_h1_once_invalid_clock(self) -> None:
        """Invalid clock (None, 0, negative, NaN, raising) -> invalid_clock, no delivery, no attempt."""
        _, store, _, _, h1, h1_rt = self._setup_due_h1_handoff(
            "r3a_invalid_clock.sqlite3", request_id="req-r3a"
        )
        attempts_before = store.list_attempts(h1.handoff_id)
        deliveries: list[watchdog.DeliveryRequest] = []
        provider_calls = 0

        def _sink(req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
            deliveries.append(req)
            return watchdog.DeliveryOutcome(
                status="accepted", receipt_id="rcpt", send_nonce=req.send_nonce
            )

        def _provider() -> tuple[watchdog.OfflineH1Runtime, ...]:
            nonlocal provider_calls
            provider_calls += 1
            return (h1_rt,)

        class _RawClockNarrowRuntime(_NarrowH1ScanRuntime):
            def read_clock(self):  # type: ignore[override]
                return self._clock()

        def _raising_clock() -> float:
            raise RuntimeError("simulated clock failure")

        coord = watchdog.H1Coordinator(offline_runtime=None, scan_runtime=None)
        cases = (
            ("none", lambda: None),
            ("zero", lambda: 0),
            ("negative", lambda: -42.5),
            ("nan", lambda: float("nan")),
            ("raising", _raising_clock),
        )
        for label, bad_clock in cases:
            with self.subTest(clock_case=label):
                rt = _RawClockNarrowRuntime(
                    clock=bad_clock,
                    guard=lambda: (True, "ok"),
                    routes={RECIP_A: ("route-syn-a", "syn-chan")},
                    sink=_sink,
                )
                res = coord.scan_h1_once(rt, h1_runtime_provider=_provider)
                self.assertIs(res["ok"], False)
                self.assertIs(res["scanned"], False)
                self.assertEqual(res["code"], "invalid_clock")
                self.assertEqual(len(deliveries), 0)
                self.assertEqual(store.list_attempts(h1.handoff_id), attempts_before)
        self.assertEqual(provider_calls, 0)

    def test_scan_h1_once_h1_runtime_unavailable(self) -> None:
        """Provider errors / malformed outputs / non-callable -> h1_runtime_unavailable, no delivery."""
        clock, store, _, _, h1, h1_rt = self._setup_due_h1_handoff(
            "r3b_provider.sqlite3", request_id="req-r3b"
        )
        attempts_before = store.list_attempts(h1.handoff_id)
        deliveries: list[watchdog.DeliveryRequest] = []
        legacy_reader_calls = 0

        def _sink(req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
            deliveries.append(req)
            return watchdog.DeliveryOutcome(
                status="accepted", receipt_id="rcpt", send_nonce=req.send_nonce
            )

        class _NarrowWithLegacyReader(_NarrowH1ScanRuntime):
            def read_h1_runtimes(self) -> tuple[watchdog.OfflineH1Runtime, ...]:
                nonlocal legacy_reader_calls
                legacy_reader_calls += 1
                return (h1_rt,)

        narrow_rt = _NarrowWithLegacyReader(
            clock=clock.now,
            guard=lambda: (True, "ok"),
            routes={RECIP_A: ("route-syn-a", "syn-chan")},
            sink=_sink,
        )
        # Bind offline_runtime=h1_rt as well to prove neither self._runtime nor read_h1_runtimes is used as fallback.
        coord = watchdog.H1Coordinator(offline_runtime=h1_rt, scan_runtime=None)

        def _raising_provider() -> tuple[watchdog.OfflineH1Runtime, ...]:
            raise RuntimeError("provider exploded")

        bad_providers: tuple[tuple[str, object], ...] = (
            ("provider_raises", _raising_provider),
            ("returns_none", lambda: None),
            ("returns_int", lambda: 123),
            ("returns_str", lambda: "not-a-runtime-iterable"),
            ("returns_mapping", lambda: {"rt": h1_rt}),
            ("contains_non_h1_runtime", lambda: (h1_rt, object())),
            ("contains_none", lambda: [None]),
            ("not_callable_none", None),
            ("not_callable_int", 99),
            ("not_callable_tuple", (h1_rt,)),
        )
        for label, provider in bad_providers:
            with self.subTest(provider_case=label):
                res = coord.scan_h1_once(
                    narrow_rt, h1_runtime_provider=provider  # type: ignore[arg-type]
                )
                self.assertIs(res["ok"], False)
                self.assertIs(res["scanned"], False)
                self.assertEqual(res["code"], "h1_runtime_unavailable")
                self.assertEqual(len(deliveries), 0)
                self.assertEqual(store.list_attempts(h1.handoff_id), attempts_before)

        # Empty iterable from provider succeeds without falling back to self._runtime or read_h1_runtimes.
        provider_calls = 0

        def _empty_provider() -> tuple[watchdog.OfflineH1Runtime, ...]:
            nonlocal provider_calls
            provider_calls += 1
            return ()

        res_empty = coord.scan_h1_once(narrow_rt, h1_runtime_provider=_empty_provider)
        self.assertIs(res_empty["ok"], True)
        self.assertIs(res_empty["scanned"], True)
        self.assertEqual(res_empty["h1"], [])
        self.assertEqual(len(deliveries), 0)
        self.assertEqual(store.list_attempts(h1.handoff_id), attempts_before)
        self.assertEqual(provider_calls, 1)
        self.assertEqual(legacy_reader_calls, 0)

    def test_scan_h1_once_malformed_narrow_runtime(self) -> None:
        """Malformed narrow runtime (missing deliver / non-bool has_delivery_sink / None) -> unqualified_binding."""
        clock, store, _, _, h1, h1_rt = self._setup_due_h1_handoff(
            "r3c_malformed_rt.sqlite3", request_id="req-r3c"
        )
        attempts_before = store.list_attempts(h1.handoff_id)
        deliveries: list[watchdog.DeliveryRequest] = []

        def _sink(req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
            deliveries.append(req)
            return watchdog.DeliveryOutcome(
                status="accepted", receipt_id="rcpt", send_nonce=req.send_nonce
            )

        class _MissingDeliverRuntime:
            has_delivery_sink = True

            def read_clock(self) -> float:
                return float(clock.now())

            def check_dispatcher_guard(self) -> tuple[bool, str]:
                return (True, "ok")

            def resolve_verified_route(self, **_kwargs):
                return (
                    watchdog.VerifiedAssigneeRoute(
                        assignee_id=RECIP_A,
                        route_id="route-syn-a",
                        channel="syn-chan",
                        authority_verified=True,
                    ),
                    "ok",
                )

        class _NonBoolSinkFlagRuntime(_MissingDeliverRuntime):
            def __init__(self, flag_value: object) -> None:
                self.has_delivery_sink = flag_value  # type: ignore[assignment]

            def deliver(self, request: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
                return _sink(request)

        # Construct coordinator with a real OfflineScanRuntime to also verify scan_runtime=None never falls back.
        _, ledger = self._open_ledger("r3c_fallback_guard_ledger.sqlite3")
        bound_scan_rt = watchdog.OfflineScanRuntime(
            ledger=ledger,
            shard_id=BOARD_MAIN,
            scanner_id="syn-scanner-r3c",
            approved_scopes=(cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),),
            clock=clock.now,
            snapshot_provider=lambda: (),
            route_resolver=lambda a, b, t, tid, rid: watchdog.VerifiedAssigneeRoute(
                assignee_id=a, route_id="route-syn-a", channel="syn-chan", authority_verified=True
            ),
            delivery_sink=_sink,
            dispatcher_guard=lambda: (True, "ok"),
        )
        coord = watchdog.H1Coordinator(offline_runtime=None, scan_runtime=bound_scan_rt)

        bad_runtimes: tuple[tuple[str, object], ...] = (
            ("missing_deliver", _MissingDeliverRuntime()),
            ("has_delivery_sink_int", _NonBoolSinkFlagRuntime(1)),
            ("has_delivery_sink_str", _NonBoolSinkFlagRuntime("true")),
            ("has_delivery_sink_none", _NonBoolSinkFlagRuntime(None)),
            ("none_no_fallback", None),
        )
        for label, bad_rt in bad_runtimes:
            with self.subTest(runtime_case=label):
                res = coord.scan_h1_once(bad_rt, h1_runtime_provider=lambda: (h1_rt,))
                self.assertIs(res["ok"], False)
                self.assertIs(res["scanned"], False)
                self.assertEqual(res["code"], "unqualified_binding")
                self.assertEqual(len(deliveries), 0)
                self.assertEqual(store.list_attempts(h1.handoff_id), attempts_before)

    def test_scan_h1_once_guard_error_and_malformed(self) -> None:
        """Guard raises -> dispatcher_guard_error; malformed return -> dispatcher_guard_malformed; no delivery."""
        clock, store, _, _, h1, h1_rt = self._setup_due_h1_handoff(
            "r3d_guard.sqlite3", request_id="req-r3d"
        )
        attempts_before = store.list_attempts(h1.handoff_id)
        deliveries: list[watchdog.DeliveryRequest] = []

        def _sink(req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
            deliveries.append(req)
            return watchdog.DeliveryOutcome(
                status="accepted", receipt_id="rcpt", send_nonce=req.send_nonce
            )

        def _raising_guard():
            raise RuntimeError("guard failure")

        coord = watchdog.H1Coordinator(offline_runtime=None, scan_runtime=None)

        rt_raise = _NarrowH1ScanRuntime(
            clock=clock.now,
            guard=_raising_guard,
            routes={RECIP_A: ("route-syn-a", "syn-chan")},
            sink=_sink,
        )
        res_err = coord.scan_h1_once(rt_raise, h1_runtime_provider=lambda: (h1_rt,))
        self.assertIs(res_err["ok"], True)
        self.assertIs(res_err["scanned"], False)
        self.assertEqual(res_err["skipped_reason"], "dispatcher_guard_error")
        self.assertEqual(len(deliveries), 0)
        self.assertEqual(store.list_attempts(h1.handoff_id), attempts_before)

        malformed_returns: tuple[tuple[str, object], ...] = (
            ("none", None),
            ("bool_only", True),
            ("short_tuple", (True,)),
            ("int_flag", (1, "ok")),
            ("non_str_reason", (True, 404)),
            ("list_not_tuple", [True, "ok"]),
        )
        for label, bad_val in malformed_returns:
            with self.subTest(guard_return=label):
                rt_bad = _NarrowH1ScanRuntime(
                    clock=clock.now,
                    guard=lambda v=bad_val: v,
                    routes={RECIP_A: ("route-syn-a", "syn-chan")},
                    sink=_sink,
                )
                res_bad = coord.scan_h1_once(rt_bad, h1_runtime_provider=lambda: (h1_rt,))
                self.assertIs(res_bad["ok"], True)
                self.assertIs(res_bad["scanned"], False)
                self.assertEqual(res_bad["skipped_reason"], "dispatcher_guard_malformed")
                self.assertEqual(len(deliveries), 0)
                self.assertEqual(store.list_attempts(h1.handoff_id), attempts_before)

    def test_sync_task_state_persona_conflict_leaves_tables_unchanged(self) -> None:
        """Unprefixed persona registered via seed_task conflicts with h1_recipients -> ValidationError, tables unchanged."""
        db_path = self._path("r3f_persona_conflict.sqlite3")
        store = self._open_store("r3f_persona_conflict.sqlite3")
        unprefixed_persona = "syn-helper-alias"
        # Confirm _validate_principal_token accepts this unprefixed persona id.
        self.assertEqual(
            handoff._validate_principal_token(unprefixed_persona, "h1_recipient"),
            unprefixed_persona,
        )

        store.seed_task(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_MAIN,
            task_id=TASK_1,
            current_manual_run_id=10,
            owner_id=OWNER_A,
            status="running",
            claim_token="claim-10",
            hold_reason=None,
            eligible_recipients=(RECIP_A,),
            personas=(unprefixed_persona,),
        )
        task_state_before = self._query_task_state_rows(db_path)
        principals_before = self._query_all_principal_rows(db_path)

        with self.assertRaises(handoff.ValidationError):
            store.sync_task_state(
                BOARD_MAIN,
                TENANT_MAIN,
                TASK_1,
                11,
                OWNER_B,
                "in_progress",
                "claim-11",
                "conflict-hold",
                (RECIP_B, unprefixed_persona),
            )

        self.assertEqual(self._query_task_state_rows(db_path), task_state_before)
        self.assertEqual(self._query_all_principal_rows(db_path), principals_before)

    def test_scan_h1_once_signature_and_no_legacy_fallbacks(self) -> None:
        """Exact signature on scan_h1_once and no read_h1_runtimes or self._runtime in scan_h1_once/helpers."""
        sig = inspect.signature(watchdog.H1Coordinator.scan_h1_once)
        params = list(sig.parameters.values())
        self.assertEqual(
            [p.name for p in params],
            ["self", "scan_runtime", "h1_runtime_provider"],
        )
        p_scan = sig.parameters["scan_runtime"]
        self.assertIn(
            p_scan.kind,
            (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.POSITIONAL_ONLY),
        )
        self.assertIs(p_scan.default, inspect.Parameter.empty)

        p_prov = sig.parameters["h1_runtime_provider"]
        self.assertEqual(p_prov.kind, inspect.Parameter.KEYWORD_ONLY)
        self.assertIs(p_prov.default, inspect.Parameter.empty)

        coord = watchdog.H1Coordinator(offline_runtime=None, scan_runtime=None)
        bound_params = list(inspect.signature(coord.scan_h1_once).parameters.values())
        self.assertEqual(
            [p.name for p in bound_params],
            ["scan_runtime", "h1_runtime_provider"],
        )
        with self.assertRaises(TypeError):
            coord.scan_h1_once()  # type: ignore[call-arg]
        with self.assertRaises(TypeError):
            coord.scan_h1_once(None)  # type: ignore[call-arg]
        with self.assertRaises(TypeError):
            coord.scan_h1_once(None, lambda: ())  # type: ignore[misc]
        with self.assertRaises(TypeError):
            coord.scan_h1_once(None, h1_runtimes=())  # type: ignore[call-arg]

        helpers = (
            watchdog.H1Coordinator.scan_h1_once,
            watchdog.H1Coordinator._is_valid_h1_scan_runtime,
            watchdog.H1Coordinator._collect_h1_runtimes_for_h1_scan,
        )
        for fn in helpers:
            src = inspect.getsource(fn)
            self.assertNotIn("read_h1_runtimes", src, msg=f"found in {fn.__qualname__}")
            self.assertNotIn("self._runtime", src, msg=f"found in {fn.__qualname__}")
            self.assertNotIn("self._scan_runtime", src, msg=f"found in {fn.__qualname__}")
            tree = ast.parse(textwrap.dedent(src))
            for node in ast.walk(tree):
                if isinstance(node, ast.Attribute):
                    self.assertNotEqual(node.attr, "read_h1_runtimes")
                    if isinstance(node.value, ast.Name) and node.value.id == "self":
                        self.assertNotIn(node.attr, ("_runtime", "_scan_runtime"))
                elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                    self.assertNotEqual(node.value, "read_h1_runtimes")


if __name__ == "__main__":
    unittest.main()
