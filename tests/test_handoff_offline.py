"""Offline H1 handoff product tests (stdlib Python 3.12, synthetic fixtures only)."""

from __future__ import annotations

import contextlib
import json
import os
import sqlite3
import tempfile
import unittest

try:
    import handoff
except ModuleNotFoundError as exc:  # Expected on initial RED before product exists.
    handoff = None
    _IMPORT_ERROR: ModuleNotFoundError | None = exc
else:
    _IMPORT_ERROR = None


BOARD_ID = "board-alpha"
TENANT_ID = "tenant-synthetic"
TASK_ID = "task-001"


class HandoffOfflineTests(unittest.TestCase):
    """Vertical-slice behavioral specification for reusable offline H1 logic."""

    def setUp(self) -> None:
        tmpdir_env = os.environ.get("TMPDIR")
        self.assertTrue(
            tmpdir_env,
            "TMPDIR must be set for disposable SQLite fixtures",
        )
        self._tmp = tempfile.TemporaryDirectory(dir=tmpdir_env, prefix="h1off_")
        self.db_path = os.path.join(self._tmp.name, "handoff_fixture.sqlite3")
        self._stores: list[object] = []

    def tearDown(self) -> None:
        for store in reversed(self._stores):
            close_fn = getattr(store, "close", None)
            if callable(close_fn):
                close_fn()
        self._stores.clear()
        self._tmp.cleanup()

    def _require_handoff(self):
        self.assertIsNotNone(
            handoff,
            f"missing capability: offline H1 module 'handoff' is absent ({_IMPORT_ERROR})",
        )
        return handoff

    def _open_store(self, db_path: str | None = None):
        mod = self._require_handoff()
        store = mod.SQLiteHandoffStore(db_path or self.db_path)
        self._stores.append(store)
        return store

    def _seed_default_task(
        self,
        store,
        *,
        manual_run_id: int = 1,
        owner_id: str = "principal-A",
        status: str = "in_progress",
        claim_token: str | None = "claim-1",
        hold_reason: str | None = None,
        eligible_recipients: tuple[str, ...] = ("principal-B",),
        personas: tuple[str, ...] = ("persona-alpha",),
    ) -> None:
        store.seed_task(
            board_id=BOARD_ID,
            tenant_id=TENANT_ID,
            task_id=TASK_ID,
            current_manual_run_id=manual_run_id,
            owner_id=owner_id,
            status=status,
            claim_token=claim_token,
            hold_reason=hold_reason,
            eligible_recipients=eligible_recipients,
            personas=personas,
        )

    def _ctx(
        self,
        principal_id: str,
        *,
        grants: frozenset[str],
        board_id: str = BOARD_ID,
        tenant_id: str = TENANT_ID,
        task_id: str = TASK_ID,
        manual_run_id: int = 1,
        persona_id: str | None = None,
    ):
        mod = self._require_handoff()
        return mod.PrincipalContext(
            principal_id=principal_id,
            scope=mod.Scope(
                board_id=board_id,
                tenant_id=tenant_id,
                task_id=task_id,
                manual_run_id=manual_run_id,
            ),
            grants=grants,
            persona_id=persona_id,
        )

    def _owner_grants(self) -> frozenset[str]:
        mod = self._require_handoff()
        return frozenset(
            {
                mod.GRANT_HANDOFF_SEND,
                mod.GRANT_REMINDER_SCAN,
                mod.GRANT_PROGRESS_WRITE,
                mod.GRANT_HEARTBEAT_WRITE,
            }
        )

    def _ack_grants(self) -> frozenset[str]:
        mod = self._require_handoff()
        return frozenset({mod.GRANT_HANDOFF_ACK})

    def _sample_payload(self, **overrides):
        mod = self._require_handoff()
        data = {
            "request_id": "req-001",
            "recipient_id": "principal-B",
            "report_kind": "intermediate",
            "summary": "Core state machine ready for review",
            "completed": "Schema and replay validation",
            "remaining": "Edge-case review by B",
            "next_action": "Inspect handoff and emit ACK",
            "artifacts": ("docs/notes.md", "src/state.py"),
        }
        data.update(overrides)
        return mod.HandoffPayload(**data)

    def test_00_missing_capability_assertion_for_handoff_module(self) -> None:
        mod = self._require_handoff()
        for symbol in (
            "SQLiteHandoffStore",
            "OfflineHandoffService",
            "SyntheticClock",
            "Scope",
            "PrincipalContext",
            "HandoffPayload",
            "NativeHeartbeat",
            "preserve_native_heartbeat",
        ):
            self.assertTrue(
                hasattr(mod, symbol),
                f"missing required offline H1 capability symbol: {symbol}",
            )

    def test_01_vertical_slice_create_canonical_comment_event_and_no_task_mutation(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_000_000)
        store = self._open_store()
        self._seed_default_task(store)
        svc = mod.OfflineHandoffService(store, clock)
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())

        result = svc.create_handoff(
            ctx_a,
            self._sample_payload(report_kind="completed"),
        )

        self.assertTrue(result.persisted)
        self.assertFalse(result.replayed)
        self.assertIsInstance(result.handoff_id, str)
        self.assertTrue(result.handoff_id.startswith("h1_"))
        self.assertIs(type(result.comment_id), int)
        self.assertGreater(result.comment_id, 0)
        # Even report_kind='completed' never implies ACK.
        self.assertFalse(result.acked)
        # Notification eligibility returned separately and admitted offline.
        self.assertTrue(result.notification.eligible)
        self.assertTrue(result.notification.admitted)
        self.assertEqual(result.notification.attempt_number, 1)
        self.assertEqual(result.notification.attempt_kind, "immediate")
        self.assertEqual(result.notification.admitted_at, 1_700_000_000)

        # Verify single-line versioned canonical comment + bound event in SQLite.
        with contextlib.closing(sqlite3.connect(self.db_path)) as conn:
            comment_row = conn.execute(
                "SELECT comment_id, author_id, manual_run_id, body, created_at FROM comments WHERE comment_id = ?",
                (result.comment_id,),
            ).fetchone()
            event_row = conn.execute(
                "SELECT comment_id, comment_digest, actor_id, handoff_id, manual_run_id, event_type "
                "FROM handoff_events WHERE comment_id = ?",
                (result.comment_id,),
            ).fetchone()

        self.assertIsNotNone(comment_row)
        self.assertIsNotNone(event_row)
        body = comment_row[3]
        self.assertNotIn("\n", body)
        self.assertNotIn("\r", body)
        self.assertTrue(body.startswith(mod.COMMENT_PREFIX))
        parsed = json.loads(body[len(mod.COMMENT_PREFIX) :])
        self.assertEqual(parsed["v"], 1)
        self.assertEqual(parsed["handoff_id"], result.handoff_id)
        self.assertEqual(parsed["server_time"], 1_700_000_000)
        self.assertEqual(parsed["report_kind"], "completed")
        self.assertEqual(event_row[0], result.comment_id)
        self.assertEqual(event_row[2], "principal-A")
        self.assertEqual(event_row[3], result.handoff_id)
        self.assertEqual(event_row[4], 1)
        self.assertEqual(event_row[5], "handoff.created")

        # Simulated successful delivery does NOT implicitly ACK.
        outcome = svc.record_attempt_result(
            ctx_a,
            handoff_id=result.handoff_id,
            attempt_id=result.notification.attempt_id,
            outcome="delivered_unacked",
            detail="simulated_ok",
        )
        self.assertTrue(outcome.applied)
        self.assertFalse(outcome.acked)
        replayed = svc.get_handoff(ctx_a, handoff_id=result.handoff_id)
        self.assertFalse(replayed.acked)

        # No ownership, status, or claim mutation.
        snap = store.get_task_snapshot(
            board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID
        )
        self.assertEqual(snap.owner_id, "principal-A")
        self.assertEqual(snap.status, "in_progress")
        self.assertEqual(snap.claim_token, "claim-1")

    def test_02_reject_identity_overrides_persona_self_ungranted_and_bad_scopes(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_000_100)
        store = self._open_store()
        self._seed_default_task(store)
        svc = mod.OfflineHandoffService(store, clock)
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())

        # Identity/authority override in mapping payload rejected.
        for forbidden_key, forbidden_val in (
            ("sender_id", "principal-A"),
            ("actor_id", "principal-A"),
            ("principal_id", "principal-A"),
            ("owner_id", "principal-A"),
            ("grants", ["handoff:send"]),
            ("manual_run_id", 1),
            ("server_time", 12345),
        ):
            raw = {
                "request_id": f"req-override-{forbidden_key}",
                "recipient_id": "principal-B",
                "report_kind": "decision",
                "summary": "Need decision",
                "completed": "Draft",
                "remaining": "Approve",
                "next_action": "Decide",
                "artifacts": (),
                forbidden_key: forbidden_val,
            }
            with self.assertRaises(mod.IdentityOverrideError):
                svc.create_handoff(ctx_a, raw)

        # Persona / self / current owner / unauthorized recipient rejected.
        for bad_recipient in ("self", "principal-A", "persona-alpha", "persona:bot", "principal-C"):
            with self.assertRaises((mod.ValidationError, mod.AuthorizationError)):
                svc.create_handoff(
                    ctx_a,
                    self._sample_payload(
                        request_id=f"req-recip-{bad_recipient}",
                        recipient_id=bad_recipient,
                    ),
                )

        # Persona or self as sender rejected.
        for bad_sender in ("self", "persona-alpha", "persona:override"):
            bad_ctx = self._ctx(bad_sender, grants=self._owner_grants())
            with self.assertRaises((mod.ValidationError, mod.AuthorizationError)):
                svc.create_handoff(bad_ctx, self._sample_payload(request_id=f"req-s-{bad_sender}"))

        # Non-owner B cannot create handoff even with send grant.
        ctx_b_send = self._ctx("principal-B", grants=self._owner_grants())
        with self.assertRaises(mod.AuthorizationError):
            svc.create_handoff(ctx_b_send, self._sample_payload(request_id="req-non-owner"))

        # Ungranted owner rejected.
        ctx_a_ungranted = self._ctx("principal-A", grants=frozenset())
        with self.assertRaises(mod.AuthorizationError):
            svc.create_handoff(ctx_a_ungranted, self._sample_payload(request_id="req-ungranted"))

        # Non-positive / non-int manual run rejected.
        for bad_run in (0, -2, True, "1"):
            bad_run_ctx = self._ctx(
                "principal-A", grants=self._owner_grants(), manual_run_id=bad_run  # type: ignore[arg-type]
            )
            with self.assertRaises(mod.ValidationError):
                svc.create_handoff(bad_run_ctx, self._sample_payload(request_id="req-bad-run"))

        # Stale run and mismatched board/tenant/task rejected.
        store.set_current_manual_run(
            board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID, manual_run_id=2
        )
        with self.assertRaises(mod.StaleRunError):
            svc.create_handoff(ctx_a, self._sample_payload(request_id="req-stale-run"))

        wrong_board = self._ctx(
            "principal-A", grants=self._owner_grants(), board_id="board-other", manual_run_id=2
        )
        with self.assertRaises(mod.ScopeMismatchError):
            svc.create_handoff(wrong_board, self._sample_payload(request_id="req-wrong-board"))

    def test_03_reject_urls_control_injection_and_unsafe_artifacts(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_000_200)
        store = self._open_store()
        self._seed_default_task(store)
        svc = mod.OfflineHandoffService(store, clock)
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())

        bad_texts = (
            "see https://example.com/spec",
            "open http://127.0.0.1:8080/x",
            "file:///etc/passwd",
            "javascript:alert(1)",
            "visit www.example.org now",
            "line1\nline2",
            "line1\rline2",
            "ansi \x1b[31mred\x1b[0m",
            "null\x00byte",
            "bidi\u202eoverride",
        )
        for idx, text in enumerate(bad_texts):
            with self.assertRaises(mod.ValidationError):
                svc.create_handoff(
                    ctx_a,
                    self._sample_payload(request_id=f"req-badtxt-{idx}", summary=text),
                )

        bad_artifacts = (
            ("/etc/passwd",),
            ("../escape.txt",),
            ("dir/../../escape.txt",),
            ("dir\\win.txt",),
            ("https://example.com/a.txt",),
            ("a.txt?token=1",),
            ("./relative.txt",),
            ("dir/file\nname.txt",),
        )
        for idx, arts in enumerate(bad_artifacts):
            with self.assertRaises(mod.ValidationError):
                svc.create_handoff(
                    ctx_a,
                    self._sample_payload(request_id=f"req-badart-{idx}", artifacts=arts),
                )

        with self.assertRaises(mod.ValidationError):
            svc.create_handoff(
                ctx_a,
                self._sample_payload(request_id="req-badkind", report_kind="unknown"),
            )

    def test_04_lost_reply_idempotent_replay_conflict_and_grants_before_replay(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_000_300)
        store = self._open_store()
        self._seed_default_task(store)
        svc = mod.OfflineHandoffService(store, clock)
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())
        payload = self._sample_payload(request_id="req-lost-reply")

        first = svc.create_handoff(ctx_a, payload)
        self.assertTrue(first.persisted)
        self.assertFalse(first.replayed)
        self.assertTrue(first.notification.admitted)
        self.assertEqual(len(store.list_attempts(first.handoff_id)), 1)

        # Check grants BEFORE replay: revoked send grant must fail instead of replaying.
        ctx_a_no_grant = self._ctx("principal-A", grants=frozenset())
        with self.assertRaises(mod.AuthorizationError):
            svc.create_handoff(ctx_a_no_grant, payload)

        # Lost reply: identical replay returns original H/comment_id and current state without new attempt.
        clock.advance(45)
        replay = svc.create_handoff(ctx_a, payload)
        self.assertTrue(replay.persisted)
        self.assertTrue(replay.replayed)
        self.assertEqual(replay.handoff_id, first.handoff_id)
        self.assertEqual(replay.comment_id, first.comment_id)
        self.assertFalse(replay.acked)
        self.assertFalse(replay.notification.admitted)
        self.assertEqual(replay.notification.reason, "idempotent_replay")
        self.assertEqual(len(store.list_attempts(first.handoff_id)), 1)

        # Conflicting duplicate with changed payload fails with conflict.
        changed = self._sample_payload(
            request_id="req-lost-reply",
            summary="Different summary on same request id",
        )
        with self.assertRaises(mod.IdempotencyConflictError):
            svc.create_handoff(ctx_a, changed)
        self.assertEqual(len(store.list_attempts(first.handoff_id)), 1)

    def test_05_real_close_reopen_independent_read_unauthorized_and_duplicate_ack(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_001_000)
        store1 = self._open_store()
        self._seed_default_task(store1, eligible_recipients=("principal-B", "principal-C"))
        svc1 = mod.OfflineHandoffService(store1, clock)
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())
        created = svc1.create_handoff(ctx_a, self._sample_payload(request_id="req-reopen"))
        store1.close()

        # Reopen fresh store on same SQLite file for independent read before ACK.
        store2 = self._open_store()
        svc2 = mod.OfflineHandoffService(store2, clock)
        before_ack = svc2.get_handoff(ctx_a, handoff_id=created.handoff_id)
        self.assertEqual(before_ack.handoff_id, created.handoff_id)
        self.assertEqual(before_ack.comment_id, created.comment_id)
        self.assertFalse(before_ack.acked)
        self.assertIsNone(before_ack.ack_receipt)

        # Unauthorized ACKs: A and C rejected with recipient_mismatch.
        ctx_a_ack = self._ctx("principal-A", grants=self._ack_grants())
        with self.assertRaises(mod.RecipientMismatchError) as exc_a:
            svc2.ack_handoff(
                ctx_a_ack,
                handoff_id=created.handoff_id,
                origin_comment_id=created.comment_id,
            )
        self.assertEqual(exc_a.exception.code, "recipient_mismatch")

        ctx_c_ack = self._ctx("principal-C", grants=self._ack_grants())
        with self.assertRaises(mod.RecipientMismatchError) as exc_c:
            svc2.ack_handoff(
                ctx_c_ack,
                handoff_id=created.handoff_id,
                origin_comment_id=created.comment_id,
            )
        self.assertEqual(exc_c.exception.code, "recipient_mismatch")

        # Ungranted B rejected before any lookup/replay.
        ctx_b_ungranted = self._ctx("principal-B", grants=frozenset())
        with self.assertRaises(mod.AuthorizationError):
            svc2.ack_handoff(
                ctx_b_ungranted,
                handoff_id=created.handoff_id,
                origin_comment_id=created.comment_id,
            )

        # Strict integer reference to original comment_id required.
        ctx_b = self._ctx("principal-B", grants=self._ack_grants())
        for bad_ref in (str(created.comment_id), True, float(created.comment_id), 0, created.comment_id + 99):
            with self.assertRaises((mod.ValidationError, mod.CommentReferenceError)):
                svc2.ack_handoff(
                    ctx_b,
                    handoff_id=created.handoff_id,
                    origin_comment_id=bad_ref,  # type: ignore[arg-type]
                )

        # Authorized B emits ACK.
        clock.advance(120)
        receipt1 = svc2.ack_handoff(
            ctx_b,
            handoff_id=created.handoff_id,
            origin_comment_id=created.comment_id,
        )
        self.assertTrue(receipt1.acked)
        self.assertEqual(receipt1.handoff_id, created.handoff_id)
        self.assertEqual(receipt1.origin_comment_id, created.comment_id)
        self.assertEqual(receipt1.acked_by, "principal-B")
        self.assertEqual(receipt1.acked_at, 1_700_001_120)
        store2.close()

        # Real close/reopen independent read BEFORE duplicate ACK.
        store3 = self._open_store()
        svc3 = mod.OfflineHandoffService(store3, clock)
        independent = svc3.get_handoff(ctx_b, handoff_id=created.handoff_id)
        self.assertTrue(independent.acked)
        self.assertEqual(independent.ack_receipt, receipt1)

        # Grants checked before duplicate ACK replay.
        with self.assertRaises(mod.AuthorizationError):
            svc3.ack_handoff(
                ctx_b_ungranted,
                handoff_id=created.handoff_id,
                origin_comment_id=created.comment_id,
            )

        # Duplicate ACK returns identical typed receipt without creating extra rows.
        clock.advance(50)
        receipt2 = svc3.ack_handoff(
            ctx_b,
            handoff_id=created.handoff_id,
            origin_comment_id=created.comment_id,
        )
        self.assertEqual(receipt2, receipt1)

        with contextlib.closing(sqlite3.connect(self.db_path)) as conn:
            ack_event_count = conn.execute(
                "SELECT COUNT(*) FROM handoff_events WHERE handoff_id = ? AND event_type = 'handoff.acked'",
                (created.handoff_id,),
            ).fetchone()[0]
        self.assertEqual(ack_event_count, 1)

        # Original request replay now reflects current acked=True without new attempt.
        replayed_create = svc3.create_handoff(
            ctx_a, self._sample_payload(request_id="req-reopen")
        )
        self.assertTrue(replayed_create.replayed)
        self.assertTrue(replayed_create.acked)
        self.assertFalse(replayed_create.notification.admitted)

        # Ownership, status, and claim still untouched.
        snap = store3.get_task_snapshot(
            board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID
        )
        self.assertEqual(snap.owner_id, "principal-A")
        self.assertEqual(snap.status, "in_progress")
        self.assertEqual(snap.claim_token, "claim-1")

    def test_06_full_history_replay_ignores_unpaired_prose_and_fails_closed(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_002_000)
        store = self._open_store()
        self._seed_default_task(store)
        svc = mod.OfflineHandoffService(store, clock)
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())

        # Unpaired prose comments (including prose claiming ACK) are ignored.
        store.add_unpaired_prose_comment(
            board_id=BOARD_ID,
            tenant_id=TENANT_ID,
            task_id=TASK_ID,
            manual_run_id=1,
            author_id="principal-B",
            body="ACK looks great to me!",
            created_at=1_700_001_999,
        )
        created = svc.create_handoff(ctx_a, self._sample_payload(request_id="req-prose"))
        store.add_unpaired_prose_comment(
            board_id=BOARD_ID,
            tenant_id=TENANT_ID,
            task_id=TASK_ID,
            manual_run_id=1,
            author_id="principal-B",
            body="Still reviewing, ACK in prose only",
            created_at=1_700_002_010,
        )
        state = svc.get_handoff(ctx_a, handoff_id=created.handoff_id)
        self.assertFalse(state.acked)

        # Inconsistency 1: tampered comment body (digest mismatch) fails closed.
        db_tamper = os.path.join(self._tmp.name, "tamper_digest.sqlite3")
        s_tamper = self._open_store(db_tamper)
        self._seed_default_task(s_tamper)
        svc_tamper = mod.OfflineHandoffService(s_tamper, clock)
        c1 = svc_tamper.create_handoff(ctx_a, self._sample_payload(request_id="req-t1"))
        with contextlib.closing(sqlite3.connect(db_tamper)) as conn, conn:
            conn.execute(
                "UPDATE comments SET body = body || ' ' WHERE comment_id = ?",
                (c1.comment_id,),
            )
            conn.commit()
        with self.assertRaises(mod.ConsistencyError):
            svc_tamper.get_handoff(ctx_a, handoff_id=c1.handoff_id)

        # Inconsistency 2: unpaired canonical H1/v1 comment without bound event fails closed.
        db_orphan_comment = os.path.join(self._tmp.name, "orphan_canonical.sqlite3")
        s_orphan = self._open_store(db_orphan_comment)
        self._seed_default_task(s_orphan)
        svc_orphan = mod.OfflineHandoffService(s_orphan, clock)
        s_orphan.add_unpaired_prose_comment(
            board_id=BOARD_ID,
            tenant_id=TENANT_ID,
            task_id=TASK_ID,
            manual_run_id=1,
            author_id="principal-A",
            body='H1/v1 {"type":"handoff.created","v":1}',
            created_at=1_700_002_020,
        )
        with self.assertRaises(mod.ConsistencyError):
            svc_orphan.get_handoff(
                ctx_a, handoff_id="h1_000000000000000000000000"
            )

    def test_07_transactional_rollback_leaves_no_orphan_comment_or_attempt(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_003_000)
        store = self._open_store()
        self._seed_default_task(store)
        svc = mod.OfflineHandoffService(store, clock)
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())

        # Force event insert failure inside SQLite after comment insert.
        with contextlib.closing(sqlite3.connect(self.db_path)) as conn, conn:
            conn.execute(
                "CREATE TRIGGER fail_event_insert "
                "BEFORE INSERT ON handoff_events "
                "BEGIN SELECT RAISE(ABORT, 'simulated_event_failure'); END;"
            )
            conn.commit()

        with self.assertRaises(sqlite3.IntegrityError):
            svc.create_handoff(ctx_a, self._sample_payload(request_id="req-rollback"))

        store.close()
        with contextlib.closing(sqlite3.connect(self.db_path)) as conn, conn:
            conn.execute("DROP TRIGGER fail_event_insert;")
            conn.commit()
            comment_count = conn.execute("SELECT COUNT(*) FROM comments").fetchone()[0]
            event_count = conn.execute("SELECT COUNT(*) FROM handoff_events").fetchone()[0]
            attempt_count = conn.execute(
                "SELECT COUNT(*) FROM sender_retry_attempts"
            ).fetchone()[0]

        self.assertEqual(comment_count, 0)
        self.assertEqual(event_count, 0)
        self.assertEqual(attempt_count, 0)

        # Now succeed creation, then force rollback on ACK.
        store2 = self._open_store()
        svc2 = mod.OfflineHandoffService(store2, clock)
        created = svc2.create_handoff(ctx_a, self._sample_payload(request_id="req-ok-then-ack-rb"))

        with contextlib.closing(sqlite3.connect(self.db_path)) as conn, conn:
            conn.execute(
                "CREATE TRIGGER fail_ack_event "
                "BEFORE INSERT ON handoff_events "
                "WHEN NEW.event_type = 'handoff.acked' "
                "BEGIN SELECT RAISE(ABORT, 'simulated_ack_failure'); END;"
            )
            conn.commit()

        ctx_b = self._ctx("principal-B", grants=self._ack_grants())
        with self.assertRaises(sqlite3.IntegrityError):
            svc2.ack_handoff(
                ctx_b,
                handoff_id=created.handoff_id,
                origin_comment_id=created.comment_id,
            )

        with contextlib.closing(sqlite3.connect(self.db_path)) as conn, conn:
            conn.execute("DROP TRIGGER fail_ack_event;")
            conn.commit()
            comment_count = conn.execute("SELECT COUNT(*) FROM comments").fetchone()[0]
        self.assertEqual(comment_count, 1)
        self.assertFalse(
            svc2.get_handoff(ctx_a, handoff_id=created.handoff_id).acked
        )

    def test_08_no_early_retry_600_and_899_boundary_900_and_no_overlap(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_010_000)
        store = self._open_store()
        self._seed_default_task(store)
        svc = mod.OfflineHandoffService(store, clock)
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())

        created = svc.create_handoff(ctx_a, self._sample_payload(request_id="req-boundary"))
        self.assertEqual(created.notification.attempt_number, 1)

        # While attempt #1 is still in_flight, overlap is blocked even past 900s.
        clock.advance(950)
        overlap = svc.admit_reminder(ctx_a, created.handoff_id)
        self.assertFalse(overlap.admitted)
        self.assertEqual(overlap.reason, "in_flight")

        # Fresh fixture for exact 600 / 899 / 900 boundary check.
        db_b = os.path.join(self._tmp.name, "boundary_900.sqlite3")
        clock_b = mod.SyntheticClock(1_700_020_000)
        store_b = self._open_store(db_b)
        self._seed_default_task(store_b)
        svc_b = mod.OfflineHandoffService(store_b, clock_b)

        c_b = svc_b.create_handoff(ctx_a, self._sample_payload(request_id="req-b900"))
        svc_b.record_attempt_result(
            ctx_a,
            handoff_id=c_b.handoff_id,
            attempt_id=c_b.notification.attempt_id,
            outcome="failed",
            detail="offline_fail",
        )

        # +600s: no early retry.
        clock_b.advance(600)
        r600 = svc_b.admit_reminder(ctx_a, c_b.handoff_id)
        self.assertFalse(r600.admitted)
        self.assertEqual(r600.reason, "cooldown")

        # +899s: still no early retry.
        clock_b.advance(299)
        r899 = svc_b.admit_reminder(ctx_a, c_b.handoff_id)
        self.assertFalse(r899.admitted)
        self.assertEqual(r899.reason, "cooldown")

        # +900s exact boundary: reminder #1 (attempt #2) admitted.
        clock_b.advance(1)
        r900 = svc_b.admit_reminder(ctx_a, c_b.handoff_id)
        self.assertTrue(r900.admitted)
        self.assertEqual(r900.attempt_number, 2)
        self.assertEqual(r900.attempt_kind, "reminder")
        self.assertEqual(r900.admitted_at, 1_700_020_900)

        # Close/reopen while attempt #2 is in_flight: restart does NOT reset or overlap.
        store_b.close()
        store_b2 = self._open_store(db_b)
        svc_b2 = mod.OfflineHandoffService(store_b2, clock_b)
        clock_b.advance(1200)
        still_inflight = svc_b2.admit_reminder(ctx_a, c_b.handoff_id)
        self.assertFalse(still_inflight.admitted)
        self.assertEqual(still_inflight.reason, "in_flight")
        self.assertEqual(len(store_b2.list_attempts(c_b.handoff_id)), 2)

    def test_09_normal_1200_scan_tick_independently_cap_and_restart_persistence(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_030_000)
        store = self._open_store()
        self._seed_default_task(store)
        svc = mod.OfflineHandoffService(store, clock)
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())

        created = svc.create_handoff(ctx_a, self._sample_payload(request_id="req-1200"))
        # Unknown outcome still consumes slot #1.
        svc.record_attempt_result(
            ctx_a,
            handoff_id=created.handoff_id,
            attempt_id=created.notification.attempt_id,
            outcome="unknown",
            detail="timeout_unknown",
        )

        # First 600s scan tick at +600s: scanned, no retry (<900s).
        clock.advance(600)
        scan600 = svc.scan_reminders(ctx_a)
        self.assertTrue(scan600.scanned)
        self.assertEqual(len(scan600.admitted), 0)
        self.assertEqual(scan600.decisions[created.handoff_id].reason, "cooldown")

        # Calling scan before next 600s interval (e.g., at +900s = +300s since last scan) respects 600s scan cadence.
        clock.advance(300)
        scan_early = svc.scan_reminders(ctx_a)
        self.assertFalse(scan_early.scanned)
        self.assertEqual(scan_early.skipped_reason, "scan_interval")
        self.assertEqual(len(scan_early.admitted), 0)

        # Normal 1200s tick (+600s since last scan, +1200s since attempt #1): admits reminder #1 (attempt #2).
        clock.advance(300)
        scan1200 = svc.scan_reminders(ctx_a)
        self.assertTrue(scan1200.scanned)
        self.assertEqual(len(scan1200.admitted), 1)
        att2 = scan1200.admitted[0]
        self.assertEqual(att2.attempt_number, 2)
        self.assertEqual(att2.attempt_kind, "reminder")
        self.assertEqual(att2.admitted_at, 1_700_031_200)

        # Simulated success unACKed still consumes slot #2.
        svc.record_attempt_result(
            ctx_a,
            handoff_id=created.handoff_id,
            attempt_id=att2.attempt_id,
            outcome="delivered_unacked",
            detail="sent_unacked",
        )

        # Restart (close & reopen) preserves scan cadence and attempt count.
        store.close()
        store2 = self._open_store()
        svc2 = mod.OfflineHandoffService(store2, clock)

        # +600s after attempt #2 (t=+1800): scan runs, cooldown blocks.
        clock.advance(600)
        scan1800 = svc2.scan_reminders(ctx_a)
        self.assertTrue(scan1800.scanned)
        self.assertEqual(len(scan1800.admitted), 0)
        self.assertEqual(scan1800.decisions[created.handoff_id].reason, "cooldown")

        # +1200s after attempt #2 (t=+2400): admits reminder #2 (attempt #3, final cap).
        clock.advance(600)
        scan2400 = svc2.scan_reminders(ctx_a)
        self.assertTrue(scan2400.scanned)
        self.assertEqual(len(scan2400.admitted), 1)
        att3 = scan2400.admitted[0]
        self.assertEqual(att3.attempt_number, 3)
        self.assertEqual(att3.attempt_kind, "reminder")
        svc2.record_attempt_result(
            ctx_a,
            handoff_id=created.handoff_id,
            attempt_id=att3.attempt_id,
            outcome="failed",
            detail="final_fail",
        )

        # Cap reached (1 immediate + 2 reminders = 3 total): further scans never admit.
        clock.advance(1200)
        scan3600 = svc2.scan_reminders(ctx_a)
        self.assertTrue(scan3600.scanned)
        self.assertEqual(len(scan3600.admitted), 0)
        self.assertEqual(scan3600.decisions[created.handoff_id].reason, "attempt_cap")
        self.assertEqual(len(store2.list_attempts(created.handoff_id)), 3)

    def test_10_ack_first_suppresses_stale_results_never_reopen_and_cold_silence(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_040_000)
        store = self._open_store()
        self._seed_default_task(store)
        svc = mod.OfflineHandoffService(store, clock)
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())
        ctx_b = self._ctx("principal-B", grants=self._ack_grants())

        created = svc.create_handoff(ctx_a, self._sample_payload(request_id="req-ack-silence"))

        # B ACKs while attempt #1 is still in_flight.
        clock.advance(100)
        receipt = svc.ack_handoff(
            ctx_b,
            handoff_id=created.handoff_id,
            origin_comment_id=created.comment_id,
        )
        self.assertTrue(receipt.acked)

        # Late/stale failure arrives for attempt #1: must NOT reopen retries or clear ACK.
        clock.advance(50)
        late = svc.record_attempt_result(
            ctx_a,
            handoff_id=created.handoff_id,
            attempt_id=created.notification.attempt_id,
            outcome="failed",
            detail="late_transport_error",
        )
        self.assertTrue(late.acked)
        self.assertFalse(late.reopened)

        # Re-delivering a stale result for an already-resolved attempt is ignored.
        duplicate_late = svc.record_attempt_result(
            ctx_a,
            handoff_id=created.handoff_id,
            attempt_id=created.notification.attempt_id,
            outcome="unknown",
            detail="duplicate_stale",
        )
        self.assertFalse(duplicate_late.applied)
        self.assertTrue(duplicate_late.stale)
        self.assertFalse(duplicate_late.reopened)

        # Cold silence across scans and close/reopen.
        store.close()
        store2 = self._open_store()
        svc2 = mod.OfflineHandoffService(store2, clock)
        clock.advance(2400)
        scan = svc2.scan_reminders(ctx_a)
        self.assertTrue(scan.scanned)
        self.assertEqual(len(scan.admitted), 0)
        self.assertEqual(scan.decisions[created.handoff_id].reason, "acked")
        direct = svc2.admit_reminder(ctx_a, created.handoff_id)
        self.assertFalse(direct.admitted)
        self.assertEqual(direct.reason, "acked")
        self.assertEqual(len(store2.list_attempts(created.handoff_id)), 1)

    def test_11_holds_and_stale_run_block_attempts(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_050_000)
        store = self._open_store()
        self._seed_default_task(store)
        svc = mod.OfflineHandoffService(store, clock)
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())

        created = svc.create_handoff(ctx_a, self._sample_payload(request_id="req-hold"))
        svc.record_attempt_result(
            ctx_a,
            handoff_id=created.handoff_id,
            attempt_id=created.notification.attempt_id,
            outcome="failed",
        )

        # Place hold on task: reminder attempt blocked even past 900s.
        store.set_task_hold(
            board_id=BOARD_ID,
            tenant_id=TENANT_ID,
            task_id=TASK_ID,
            hold_reason="operator_hold",
        )
        clock.advance(1200)
        blocked_hold = svc.admit_reminder(ctx_a, created.handoff_id)
        self.assertFalse(blocked_hold.admitted)
        self.assertEqual(blocked_hold.reason, "hold")
        scan_hold = svc.scan_reminders(ctx_a)
        self.assertEqual(len(scan_hold.admitted), 0)
        self.assertEqual(scan_hold.decisions[created.handoff_id].reason, "hold")
        self.assertEqual(len(store.list_attempts(created.handoff_id)), 1)

        # Creating a new handoff while on hold persists truth separately but blocks immediate attempt.
        created_while_held = svc.create_handoff(
            ctx_a, self._sample_payload(request_id="req-during-hold")
        )
        self.assertTrue(created_while_held.persisted)
        self.assertFalse(created_while_held.notification.eligible)
        self.assertFalse(created_while_held.notification.admitted)
        self.assertEqual(created_while_held.notification.reason, "hold")

        # Lift hold, advance manual run to 2 -> run=1 handoff is stale and attempts blocked.
        store.set_task_hold(
            board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID, hold_reason=None
        )
        store.set_current_manual_run(
            board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID, manual_run_id=2
        )
        clock.advance(1200)
        ctx_a_run2 = self._ctx("principal-A", grants=self._owner_grants(), manual_run_id=2)
        blocked_stale = svc.admit_reminder(ctx_a_run2, created.handoff_id)
        self.assertFalse(blocked_stale.admitted)
        self.assertEqual(blocked_stale.reason, "stale_run")
        self.assertEqual(len(store.list_attempts(created.handoff_id)), 1)

    def test_12_owner_novel_progress_vs_manual_heartbeat_and_native_heartbeat(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_060_000)
        store = self._open_store()
        self._seed_default_task(store)
        svc = mod.OfflineHandoffService(store, clock)
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())
        ctx_b = self._ctx("principal-B", grants=self._owner_grants() | self._ack_grants())

        created = svc.create_handoff(ctx_a, self._sample_payload(request_id="req-progress"))

        # Non-owner cannot record progress.
        with self.assertRaises(mod.AuthorizationError):
            svc.record_progress(ctx_b, evidence="non-owner-step")

        # Owner novel progress advances progress_seq and last_progress_at, does not ACK.
        clock.advance(60)
        p1 = svc.record_progress(ctx_a, evidence="checkpoint-1: parser done")
        self.assertTrue(p1.advanced)
        self.assertFalse(p1.duplicate)
        self.assertEqual(p1.progress_seq, 1)
        self.assertEqual(p1.last_progress_at, 1_700_060_060)

        # Duplicate evidence does NOT advance progress.
        clock.advance(60)
        p_dup = svc.record_progress(ctx_a, evidence="checkpoint-1: parser done")
        self.assertFalse(p_dup.advanced)
        self.assertTrue(p_dup.duplicate)
        self.assertEqual(p_dup.progress_seq, 1)
        self.assertEqual(p_dup.last_progress_at, 1_700_060_060)

        # Inspected manual heartbeat records liveness but does NOT advance progress or ACK.
        clock.advance(60)
        inspection = svc.inspect_task_for_heartbeat(ctx_a, summary="waiting on B")
        hb = svc.record_manual_heartbeat(
            ctx_a, inspection=inspection, note="waiting on B"
        )
        self.assertTrue(hb.recorded)
        self.assertFalse(hb.advances_progress)
        self.assertFalse(hb.implies_ack)
        self.assertEqual(hb.heartbeat_count, 1)
        self.assertEqual(hb.progress_seq, 1)
        self.assertEqual(hb.last_progress_at, 1_700_060_060)

        # Progress & heartbeat did NOT implicitly ACK handoff.
        self.assertFalse(
            svc.get_handoff(ctx_a, handoff_id=created.handoff_id).acked
        )

        # ACK by B does NOT advance progress.
        clock.advance(60)
        svc.ack_handoff(
            ctx_b,
            handoff_id=created.handoff_id,
            origin_comment_id=created.comment_id,
        )
        snap = store.get_task_snapshot(
            board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID
        )
        self.assertEqual(snap.progress_seq, 1)
        self.assertEqual(snap.last_progress_at, 1_700_060_060)
        self.assertEqual(snap.manual_heartbeat_count, 1)

        # Native heartbeat preserved with NO registration, no progress advance, no implicit ACK.
        native = mod.NativeHeartbeat(
            source="native-runtime",
            timestamp=clock.now(),
            token="hb-native-1",
        )
        preserved = mod.preserve_native_heartbeat(native)
        self.assertTrue(preserved.preserved)
        self.assertFalse(preserved.requires_registration)
        self.assertFalse(preserved.advances_progress)
        self.assertFalse(preserved.implies_ack)
        self.assertEqual(preserved.beat, native)

    def _assert_strict_ack_receipt(
        self,
        receipt: object,
        *,
        handoff_id: str,
        origin_comment_id: int,
        acked_by: str,
        acked_at: int,
        manual_run_id: int,
    ) -> None:
        mod = self._require_handoff()
        self.assertIsInstance(receipt, mod.AckReceipt)
        self.assertIs(type(receipt.handoff_id), str)
        self.assertIs(type(receipt.origin_comment_id), int)
        self.assertIs(type(receipt.ack_comment_id), int)
        self.assertIs(type(receipt.ack_event_id), int)
        self.assertIs(type(receipt.acked_by), str)
        self.assertIs(type(receipt.acked_at), int)
        self.assertIs(type(receipt.manual_run_id), int)
        self.assertIs(type(receipt.acked), bool)
        self.assertEqual(receipt.handoff_id, handoff_id)
        self.assertEqual(receipt.origin_comment_id, origin_comment_id)
        self.assertGreater(receipt.ack_comment_id, 0)
        self.assertGreater(receipt.ack_event_id, 0)
        self.assertEqual(receipt.acked_by, acked_by)
        self.assertEqual(receipt.acked_at, acked_at)
        self.assertEqual(receipt.manual_run_id, manual_run_id)
        self.assertTrue(receipt.acked)

    def _table_counts(self, db_path: str) -> tuple[int, int, int]:
        with contextlib.closing(sqlite3.connect(db_path)) as conn:
            c_cnt = conn.execute("SELECT COUNT(*) FROM comments").fetchone()[0]
            e_cnt = conn.execute("SELECT COUNT(*) FROM handoff_events").fetchone()[0]
            a_cnt = conn.execute("SELECT COUNT(*) FROM sender_retry_attempts").fetchone()[0]
        return (c_cnt, e_cnt, a_cnt)

    def test_13_ack_revalidates_run_owner_and_recipient_first_and_duplicate(self) -> None:
        mod = self._require_handoff()
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())
        ctx_b = self._ctx("principal-B", grants=self._ack_grants())
        ctx_c = self._ctx("principal-C", grants=self._ack_grants())

        # (a) Owner change BEFORE first ACK -> refused without state change.
        db_owner_first = os.path.join(self._tmp.name, "ack_owner_first.sqlite3")
        clock = mod.SyntheticClock(1_700_100_000)
        s1 = self._open_store(db_owner_first)
        self._seed_default_task(s1, eligible_recipients=("principal-B", "principal-C"))
        svc1 = mod.OfflineHandoffService(s1, clock)
        h1 = svc1.create_handoff(ctx_a, self._sample_payload(request_id="req-ack-own-1"))
        before_counts = self._table_counts(db_owner_first)
        with contextlib.closing(sqlite3.connect(db_owner_first)) as conn, conn:
            conn.execute(
                "UPDATE task_state SET owner_id = 'principal-D' WHERE board_id = ? AND tenant_id = ? AND task_id = ?",
                (BOARD_ID, TENANT_ID, TASK_ID),
            )
            conn.commit()
        with self.assertRaises(mod.AuthorizationError):
            svc1.ack_handoff(ctx_b, handoff_id=h1.handoff_id, origin_comment_id=h1.comment_id)
        self.assertEqual(self._table_counts(db_owner_first), before_counts)

        # (b) Owner change AFTER valid cold B ACK, BEFORE duplicate ACK -> refused without state change.
        db_owner_dup = os.path.join(self._tmp.name, "ack_owner_dup.sqlite3")
        s2 = self._open_store(db_owner_dup)
        self._seed_default_task(s2, eligible_recipients=("principal-B", "principal-C"))
        svc2 = mod.OfflineHandoffService(s2, clock)
        h2 = svc2.create_handoff(ctx_a, self._sample_payload(request_id="req-ack-own-2"))
        s2.close()
        s2_reopen = self._open_store(db_owner_dup)
        svc2_reopen = mod.OfflineHandoffService(s2_reopen, clock)
        # Preserve A/C mismatch before valid cold B ACK.
        with self.assertRaises(mod.RecipientMismatchError) as exc_a:
            svc2_reopen.ack_handoff(
                self._ctx("principal-A", grants=self._ack_grants()),
                handoff_id=h2.handoff_id,
                origin_comment_id=h2.comment_id,
            )
        self.assertEqual(exc_a.exception.code, "recipient_mismatch")
        with self.assertRaises(mod.RecipientMismatchError) as exc_c:
            svc2_reopen.ack_handoff(ctx_c, handoff_id=h2.handoff_id, origin_comment_id=h2.comment_id)
        self.assertEqual(exc_c.exception.code, "recipient_mismatch")
        # Valid cold B ACK succeeds.
        clock.advance(30)
        receipt_ok = svc2_reopen.ack_handoff(ctx_b, handoff_id=h2.handoff_id, origin_comment_id=h2.comment_id)
        self.assertTrue(receipt_ok.acked)
        counts_after_ack = self._table_counts(db_owner_dup)
        with contextlib.closing(sqlite3.connect(db_owner_dup)) as conn, conn:
            conn.execute(
                "UPDATE task_state SET owner_id = 'principal-D' WHERE board_id = ? AND tenant_id = ? AND task_id = ?",
                (BOARD_ID, TENANT_ID, TASK_ID),
            )
            conn.commit()
        with self.assertRaises(mod.AuthorizationError):
            svc2_reopen.ack_handoff(ctx_b, handoff_id=h2.handoff_id, origin_comment_id=h2.comment_id)
        self.assertEqual(self._table_counts(db_owner_dup), counts_after_ack)

        # (c) Recipient removal BEFORE first ACK (owner still A) -> refused without state change.
        db_recip_first = os.path.join(self._tmp.name, "ack_recip_first.sqlite3")
        s3 = self._open_store(db_recip_first)
        self._seed_default_task(s3, eligible_recipients=("principal-B", "principal-C"))
        svc3 = mod.OfflineHandoffService(s3, clock)
        h3 = svc3.create_handoff(ctx_a, self._sample_payload(request_id="req-ack-rec-1"))
        counts_h3 = self._table_counts(db_recip_first)
        with contextlib.closing(sqlite3.connect(db_recip_first)) as conn, conn:
            conn.execute(
                "DELETE FROM task_principals WHERE board_id = ? AND tenant_id = ? AND task_id = ? AND principal_id = 'principal-B'",
                (BOARD_ID, TENANT_ID, TASK_ID),
            )
            conn.commit()
        with self.assertRaises(mod.AuthorizationError):
            svc3.ack_handoff(ctx_b, handoff_id=h3.handoff_id, origin_comment_id=h3.comment_id)
        self.assertEqual(self._table_counts(db_recip_first), counts_h3)

        # (d) Recipient removal AFTER valid ACK, BEFORE duplicate ACK -> refused without state change.
        db_recip_dup = os.path.join(self._tmp.name, "ack_recip_dup.sqlite3")
        s4 = self._open_store(db_recip_dup)
        self._seed_default_task(s4, eligible_recipients=("principal-B", "principal-C"))
        svc4 = mod.OfflineHandoffService(s4, clock)
        h4 = svc4.create_handoff(ctx_a, self._sample_payload(request_id="req-ack-rec-2"))
        svc4.ack_handoff(ctx_b, handoff_id=h4.handoff_id, origin_comment_id=h4.comment_id)
        counts_h4 = self._table_counts(db_recip_dup)
        with contextlib.closing(sqlite3.connect(db_recip_dup)) as conn, conn:
            conn.execute(
                "UPDATE task_principals SET is_eligible_recipient = 0 WHERE board_id = ? AND tenant_id = ? AND task_id = ? AND principal_id = 'principal-B'",
                (BOARD_ID, TENANT_ID, TASK_ID),
            )
            conn.commit()
        with self.assertRaises(mod.AuthorizationError):
            svc4.ack_handoff(ctx_b, handoff_id=h4.handoff_id, origin_comment_id=h4.comment_id)
        self.assertEqual(self._table_counts(db_recip_dup), counts_h4)

        # (e) Recipient turned persona BEFORE first ACK -> refused without state change.
        db_recip_persona = os.path.join(self._tmp.name, "ack_recip_persona.sqlite3")
        s5 = self._open_store(db_recip_persona)
        self._seed_default_task(s5, eligible_recipients=("principal-B",))
        svc5 = mod.OfflineHandoffService(s5, clock)
        h5 = svc5.create_handoff(ctx_a, self._sample_payload(request_id="req-ack-persona"))
        counts_h5 = self._table_counts(db_recip_persona)
        with contextlib.closing(sqlite3.connect(db_recip_persona)) as conn, conn:
            conn.execute(
                "UPDATE task_principals SET is_persona = 1, is_eligible_recipient = 0 WHERE board_id = ? AND tenant_id = ? AND task_id = ? AND principal_id = 'principal-B'",
                (BOARD_ID, TENANT_ID, TASK_ID),
            )
            conn.commit()
        with self.assertRaises(mod.ValidationError):
            svc5.ack_handoff(ctx_b, handoff_id=h5.handoff_id, origin_comment_id=h5.comment_id)
        self.assertEqual(self._table_counts(db_recip_persona), counts_h5)

        # (f) Stale manual run BEFORE duplicate ACK -> refused without state change.
        db_stale_dup = os.path.join(self._tmp.name, "ack_stale_dup.sqlite3")
        s6 = self._open_store(db_stale_dup)
        self._seed_default_task(s6, eligible_recipients=("principal-B",))
        svc6 = mod.OfflineHandoffService(s6, clock)
        h6 = svc6.create_handoff(ctx_a, self._sample_payload(request_id="req-ack-stale"))
        svc6.ack_handoff(ctx_b, handoff_id=h6.handoff_id, origin_comment_id=h6.comment_id)
        counts_h6 = self._table_counts(db_stale_dup)
        s6.set_current_manual_run(board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID, manual_run_id=2)
        with self.assertRaises(mod.StaleRunError):
            svc6.ack_handoff(ctx_b, handoff_id=h6.handoff_id, origin_comment_id=h6.comment_id)
        ctx_b_run2 = self._ctx("principal-B", grants=self._ack_grants(), manual_run_id=2)
        with self.assertRaises(mod.StaleRunError):
            svc6.ack_handoff(ctx_b_run2, handoff_id=h6.handoff_id, origin_comment_id=h6.comment_id)
        self.assertEqual(self._table_counts(db_stale_dup), counts_h6)

    def test_14_attempts_revalidate_owner_and_recipient_postcommit_direct_and_scan(self) -> None:
        mod = self._require_handoff()
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())

        class _PostCommitMutatingStore(mod.SQLiteHandoffStore):
            def __init__(self, db_path: str, on_after_commit) -> None:
                self._on_after_commit = on_after_commit
                self._armed = False
                super().__init__(db_path)

            def arm_once(self) -> None:
                self._armed = True

            @contextlib.contextmanager
            def transaction(self, *, write: bool):
                with super().transaction(write=write) as cur:
                    yield cur
                if write and self._armed:
                    self._armed = False
                    self._on_after_commit()

        # (a1) Immediate postcommit: owner changes between Tx1 commit and Tx2 attempt admission.
        db_pc_owner = os.path.join(self._tmp.name, "pc_owner.sqlite3")
        clock = mod.SyntheticClock(1_700_200_000)

        def _change_owner_pc() -> None:
            with contextlib.closing(sqlite3.connect(db_pc_owner)) as conn, conn:
                conn.execute(
                    "UPDATE task_state SET owner_id = 'principal-D' WHERE board_id = ? AND tenant_id = ? AND task_id = ?",
                    (BOARD_ID, TENANT_ID, TASK_ID),
                )
                conn.commit()

        s_pc_owner = _PostCommitMutatingStore(db_pc_owner, _change_owner_pc)
        self._stores.append(s_pc_owner)
        self._seed_default_task(s_pc_owner)
        s_pc_owner.arm_once()
        res_pc_owner = mod.OfflineHandoffService(s_pc_owner, clock).create_handoff(
            ctx_a, self._sample_payload(request_id="req-pc-owner")
        )
        self.assertTrue(res_pc_owner.persisted)
        self.assertFalse(res_pc_owner.notification.eligible)
        self.assertFalse(res_pc_owner.notification.admitted)
        self.assertEqual(len(s_pc_owner.list_attempts(res_pc_owner.handoff_id)), 0)

        # (a2) Immediate postcommit: recipient B removed between Tx1 commit and Tx2 attempt admission.
        db_pc_recip = os.path.join(self._tmp.name, "pc_recip.sqlite3")

        def _remove_recip_pc() -> None:
            with contextlib.closing(sqlite3.connect(db_pc_recip)) as conn, conn:
                conn.execute(
                    "DELETE FROM task_principals WHERE board_id = ? AND tenant_id = ? AND task_id = ? AND principal_id = 'principal-B'",
                    (BOARD_ID, TENANT_ID, TASK_ID),
                )
                conn.commit()

        s_pc_recip = _PostCommitMutatingStore(db_pc_recip, _remove_recip_pc)
        self._stores.append(s_pc_recip)
        self._seed_default_task(s_pc_recip)
        s_pc_recip.arm_once()
        res_pc_recip = mod.OfflineHandoffService(s_pc_recip, clock).create_handoff(
            ctx_a, self._sample_payload(request_id="req-pc-recip")
        )
        self.assertTrue(res_pc_recip.persisted)
        self.assertFalse(res_pc_recip.notification.eligible)
        self.assertFalse(res_pc_recip.notification.admitted)
        self.assertEqual(len(s_pc_recip.list_attempts(res_pc_recip.handoff_id)), 0)

        # (b1) Direct admit_reminder: owner changed independently -> refused, no attempt written.
        db_dir_owner = os.path.join(self._tmp.name, "dir_owner.sqlite3")
        clock_d = mod.SyntheticClock(1_700_210_000)
        s_do = self._open_store(db_dir_owner)
        self._seed_default_task(s_do)
        svc_do = mod.OfflineHandoffService(s_do, clock_d)
        h_do = svc_do.create_handoff(ctx_a, self._sample_payload(request_id="req-do"))
        svc_do.record_attempt_result(
            ctx_a, handoff_id=h_do.handoff_id, attempt_id=h_do.notification.attempt_id, outcome="failed"
        )
        clock_d.advance(900)
        with contextlib.closing(sqlite3.connect(db_dir_owner)) as conn, conn:
            conn.execute(
                "UPDATE task_state SET owner_id = 'principal-D' WHERE board_id = ? AND tenant_id = ? AND task_id = ?",
                (BOARD_ID, TENANT_ID, TASK_ID),
            )
            conn.commit()
        with self.assertRaises(mod.AuthorizationError):
            svc_do.admit_reminder(ctx_a, h_do.handoff_id)
        self.assertEqual(len(s_do.list_attempts(h_do.handoff_id)), 1)

        # (b2) Direct admit_reminder: recipient removed independently (owner still A) -> refused, no attempt written.
        db_dir_recip = os.path.join(self._tmp.name, "dir_recip.sqlite3")
        clock_dr = mod.SyntheticClock(1_700_220_000)
        s_dr = self._open_store(db_dir_recip)
        self._seed_default_task(s_dr)
        svc_dr = mod.OfflineHandoffService(s_dr, clock_dr)
        h_dr = svc_dr.create_handoff(ctx_a, self._sample_payload(request_id="req-dr"))
        svc_dr.record_attempt_result(
            ctx_a, handoff_id=h_dr.handoff_id, attempt_id=h_dr.notification.attempt_id, outcome="failed"
        )
        clock_dr.advance(900)
        with contextlib.closing(sqlite3.connect(db_dir_recip)) as conn, conn:
            conn.execute(
                "DELETE FROM task_principals WHERE board_id = ? AND tenant_id = ? AND task_id = ? AND principal_id = 'principal-B'",
                (BOARD_ID, TENANT_ID, TASK_ID),
            )
            conn.commit()
        dec_dr = svc_dr.admit_reminder(ctx_a, h_dr.handoff_id)
        self.assertFalse(dec_dr.eligible)
        self.assertFalse(dec_dr.admitted)
        self.assertEqual(len(s_dr.list_attempts(h_dr.handoff_id)), 1)

        # (c) Scan reminders: recipient B removed while C remains eligible -> B refused, C admitted.
        db_scan_recip = os.path.join(self._tmp.name, "scan_recip.sqlite3")
        clock_sr = mod.SyntheticClock(1_700_230_000)
        s_sr = self._open_store(db_scan_recip)
        self._seed_default_task(s_sr, eligible_recipients=("principal-B", "principal-C"))
        svc_sr = mod.OfflineHandoffService(s_sr, clock_sr)
        h_b = svc_sr.create_handoff(ctx_a, self._sample_payload(request_id="req-sr-b", recipient_id="principal-B"))
        h_c = svc_sr.create_handoff(ctx_a, self._sample_payload(request_id="req-sr-c", recipient_id="principal-C"))
        svc_sr.record_attempt_result(
            ctx_a, handoff_id=h_b.handoff_id, attempt_id=h_b.notification.attempt_id, outcome="failed"
        )
        svc_sr.record_attempt_result(
            ctx_a, handoff_id=h_c.handoff_id, attempt_id=h_c.notification.attempt_id, outcome="failed"
        )
        clock_sr.advance(1200)
        with contextlib.closing(sqlite3.connect(db_scan_recip)) as conn, conn:
            conn.execute(
                "DELETE FROM task_principals WHERE board_id = ? AND tenant_id = ? AND task_id = ? AND principal_id = 'principal-B'",
                (BOARD_ID, TENANT_ID, TASK_ID),
            )
            conn.commit()
        scan_sr = svc_sr.scan_reminders(ctx_a)
        self.assertTrue(scan_sr.scanned)
        self.assertFalse(scan_sr.decisions[h_b.handoff_id].admitted)
        self.assertFalse(scan_sr.decisions[h_b.handoff_id].eligible)
        self.assertTrue(scan_sr.decisions[h_c.handoff_id].admitted)
        self.assertEqual(len(s_sr.list_attempts(h_b.handoff_id)), 1)
        self.assertEqual(len(s_sr.list_attempts(h_c.handoff_id)), 2)

    def test_15_raw_history_internal_and_scoped_cold_reads_authorized(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_300_000)
        s1 = self._open_store()
        self._seed_default_task(s1, eligible_recipients=("principal-B", "principal-C"))
        svc1 = mod.OfflineHandoffService(s1, clock)
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())
        h_ab = svc1.create_handoff(ctx_a, self._sample_payload(request_id="req-read-ab", recipient_id="principal-B"))
        h_ac = svc1.create_handoff(ctx_a, self._sample_payload(request_id="req-read-ac", recipient_id="principal-C"))

        # Raw history replay must remain internal (no public unguarded replay_handoffs).
        self.assertFalse(hasattr(svc1, "replay_handoffs"))
        # Unguarded get_handoff without bound PrincipalContext must fail.
        with self.assertRaises(TypeError):
            svc1.get_handoff(  # type: ignore[call-arg]
                board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID, handoff_id=h_ab.handoff_id
            )
        s1.close()

        # Real close/reopen cold reads via bound context and existing operation grants.
        s2 = self._open_store()
        svc2 = mod.OfflineHandoffService(s2, clock)

        ctx_a_send = self._ctx("principal-A", grants=frozenset({mod.GRANT_HANDOFF_SEND}))
        ctx_a_scan = self._ctx("principal-A", grants=frozenset({mod.GRANT_REMINDER_SCAN}))
        ctx_b_ack = self._ctx("principal-B", grants=self._ack_grants())
        self.assertEqual(svc2.get_handoff(ctx_a_send, handoff_id=h_ab.handoff_id).handoff_id, h_ab.handoff_id)
        self.assertEqual(svc2.get_handoff(ctx_a_scan, handoff_id=h_ab.handoff_id).handoff_id, h_ab.handoff_id)
        self.assertEqual(svc2.get_handoff(ctx_b_ack, handoff_id=h_ab.handoff_id).handoff_id, h_ab.handoff_id)

        # Ungranted or wrong-operation-grant contexts rejected.
        for bad_ctx in (
            self._ctx("principal-A", grants=frozenset()),
            self._ctx("principal-B", grants=frozenset()),
            self._ctx("principal-A", grants=self._ack_grants()),
            self._ctx("principal-A", grants=frozenset({mod.GRANT_PROGRESS_WRITE})),
            self._ctx("principal-B", grants=frozenset({mod.GRANT_HANDOFF_SEND})),
        ):
            with self.assertRaises(mod.AuthorizationError):
                svc2.get_handoff(bad_ctx, handoff_id=h_ab.handoff_id)

        # Unrelated records rejected: C cannot read A->B; B cannot read A->C.
        ctx_c_all = self._ctx("principal-C", grants=self._owner_grants() | self._ack_grants())
        with self.assertRaises(mod.AuthorizationError):
            svc2.get_handoff(ctx_c_all, handoff_id=h_ab.handoff_id)
        with self.assertRaises(mod.AuthorizationError):
            svc2.get_handoff(ctx_b_ack, handoff_id=h_ac.handoff_id)

        # Stale manual run rejected.
        s2.set_current_manual_run(board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID, manual_run_id=2)
        with self.assertRaises(mod.StaleRunError):
            svc2.get_handoff(ctx_a_send, handoff_id=h_ab.handoff_id)
        with self.assertRaises(mod.StaleRunError):
            svc2.get_handoff(
                self._ctx("principal-A", grants=self._owner_grants(), manual_run_id=2),
                handoff_id=h_ab.handoff_id,
            )

        # Restore run 1, remove B -> B cannot cold-read; change owner -> neither A nor B can cold-read.
        s2.set_current_manual_run(board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID, manual_run_id=1)
        with contextlib.closing(sqlite3.connect(self.db_path)) as conn, conn:
            conn.execute(
                "DELETE FROM task_principals WHERE board_id = ? AND tenant_id = ? AND task_id = ? AND principal_id = 'principal-B'",
                (BOARD_ID, TENANT_ID, TASK_ID),
            )
            conn.commit()
        with self.assertRaises(mod.AuthorizationError):
            svc2.get_handoff(ctx_b_ack, handoff_id=h_ab.handoff_id)
        with contextlib.closing(sqlite3.connect(self.db_path)) as conn, conn:
            conn.execute(
                "UPDATE task_state SET owner_id = 'principal-D' WHERE board_id = ? AND tenant_id = ? AND task_id = ?",
                (BOARD_ID, TENANT_ID, TASK_ID),
            )
            conn.commit()
        with self.assertRaises(mod.AuthorizationError):
            svc2.get_handoff(ctx_a_send, handoff_id=h_ab.handoff_id)

    def test_16_reject_stale_and_nonowner_scan_before_cadence_and_valid_same_tick(self) -> None:
        mod = self._require_handoff()
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())
        ctx_c = self._ctx("principal-C", grants=self._owner_grants())

        # (a) Non-owner scan rejected before writing cadence; same-tick owner scan succeeds.
        db_no = os.path.join(self._tmp.name, "scan_nonowner.sqlite3")
        clock = mod.SyntheticClock(1_700_400_000)
        s_no = self._open_store(db_no)
        self._seed_default_task(s_no, eligible_recipients=("principal-B", "principal-C"))
        svc_no = mod.OfflineHandoffService(s_no, clock)
        h_no = svc_no.create_handoff(ctx_a, self._sample_payload(request_id="req-scan-no"))
        svc_no.record_attempt_result(
            ctx_a, handoff_id=h_no.handoff_id, attempt_id=h_no.notification.attempt_id, outcome="failed"
        )
        clock.advance(1200)
        with self.assertRaises(mod.AuthorizationError):
            svc_no.scan_reminders(ctx_c)
        with contextlib.closing(sqlite3.connect(db_no)) as conn:
            scan_rows = conn.execute("SELECT last_scan_at FROM sender_scan_state").fetchall()
        self.assertEqual(scan_rows, [])
        self.assertEqual(len(s_no.list_attempts(h_no.handoff_id)), 1)
        # Valid owner scan on the exact SAME tick succeeds and admits reminder #1.
        same_tick = svc_no.scan_reminders(ctx_a)
        self.assertTrue(same_tick.scanned)
        self.assertEqual(len(same_tick.admitted), 1)
        self.assertEqual(same_tick.admitted[0].attempt_number, 2)

        # (b) Stale run scan rejected before writing cadence (both empty and existing cadence); same-tick current owner succeeds.
        db_st = os.path.join(self._tmp.name, "scan_stale.sqlite3")
        clock_s = mod.SyntheticClock(1_700_410_000)
        s_st = self._open_store(db_st)
        self._seed_default_task(s_st, manual_run_id=2)
        svc_st = mod.OfflineHandoffService(s_st, clock_s)
        ctx_a_run2 = self._ctx("principal-A", grants=self._owner_grants(), manual_run_id=2)
        ctx_a_run1 = self._ctx("principal-A", grants=self._owner_grants(), manual_run_id=1)
        h_st = svc_st.create_handoff(ctx_a_run2, self._sample_payload(request_id="req-scan-st"))
        svc_st.record_attempt_result(
            ctx_a_run2, handoff_id=h_st.handoff_id, attempt_id=h_st.notification.attempt_id, outcome="failed"
        )
        # Establish prior scan at +600s.
        clock_s.advance(600)
        first_scan = svc_st.scan_reminders(ctx_a_run2)
        self.assertTrue(first_scan.scanned)
        self.assertEqual(len(first_scan.admitted), 0)
        # Advance to +1200s; stale run=1 scan must fail without updating last_scan_at.
        clock_s.advance(600)
        with self.assertRaises(mod.StaleRunError):
            svc_st.scan_reminders(ctx_a_run1)
        with contextlib.closing(sqlite3.connect(db_st)) as conn:
            last_scan = conn.execute("SELECT last_scan_at FROM sender_scan_state").fetchone()[0]
        self.assertEqual(last_scan, 1_700_410_600)
        self.assertEqual(len(s_st.list_attempts(h_st.handoff_id)), 1)
        # Valid current-run owner scan on the exact SAME tick succeeds and admits reminder #1.
        valid_scan = svc_st.scan_reminders(ctx_a_run2)
        self.assertTrue(valid_scan.scanned)
        self.assertEqual(len(valid_scan.admitted), 1)
        self.assertEqual(valid_scan.admitted[0].attempt_number, 2)

    def test_17_reject_attempt_result_for_wrong_run_before_writes(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_500_000)
        store = self._open_store()
        self._seed_default_task(store, manual_run_id=1)
        svc = mod.OfflineHandoffService(store, clock)
        ctx_a_r1 = self._ctx("principal-A", grants=self._owner_grants(), manual_run_id=1)
        ctx_a_r2 = self._ctx("principal-A", grants=self._owner_grants(), manual_run_id=2)

        created = svc.create_handoff(ctx_a_r1, self._sample_payload(request_id="req-res-run"))
        att_id = created.notification.attempt_id

        # Wrong ctx run while task is on run 1 -> rejected before writes.
        with self.assertRaises(mod.StaleRunError):
            svc.record_attempt_result(
                ctx_a_r2, handoff_id=created.handoff_id, attempt_id=att_id, outcome="failed", detail="wrong_ctx"
            )
        att = store.list_attempts(created.handoff_id)[0]
        self.assertEqual(att.status, "in_flight")
        self.assertIsNone(att.resolved_at)
        self.assertIsNone(att.outcome_detail)

        # Advance task to run 2: both stale ctx (run 1) and current ctx (run 2 on run-1 attempt) rejected before writes.
        store.set_current_manual_run(board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID, manual_run_id=2)
        with self.assertRaises(mod.StaleRunError):
            svc.record_attempt_result(
                ctx_a_r1, handoff_id=created.handoff_id, attempt_id=att_id, outcome="failed", detail="stale_ctx"
            )
        with self.assertRaises(mod.StaleRunError):
            svc.record_attempt_result(
                ctx_a_r2, handoff_id=created.handoff_id, attempt_id=att_id, outcome="failed", detail="wrong_handoff_run"
            )
        att_after = store.list_attempts(created.handoff_id)[0]
        self.assertEqual(att_after.status, "in_flight")
        self.assertIsNone(att_after.resolved_at)
        self.assertIsNone(att_after.outcome_detail)

    def test_18_ack_event_payload_digest_mismatch_fails_closed(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_600_000)
        store = self._open_store()
        self._seed_default_task(store)
        svc = mod.OfflineHandoffService(store, clock)
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())
        ctx_b = self._ctx("principal-B", grants=self._ack_grants())

        created = svc.create_handoff(ctx_a, self._sample_payload(request_id="req-ack-digest"))
        receipt = svc.ack_handoff(ctx_b, handoff_id=created.handoff_id, origin_comment_id=created.comment_id)
        store.close()

        # Mutate ONLY handoff_events.payload_digest on the handoff.acked row (everything else intact).
        with contextlib.closing(sqlite3.connect(self.db_path)) as conn, conn:
            orig_digest = conn.execute(
                "SELECT payload_digest FROM handoff_events WHERE event_id = ?",
                (receipt.ack_event_id,),
            ).fetchone()[0]
            bad_digest = ("0" if orig_digest[0] != "0" else "1") + orig_digest[1:]
            conn.execute(
                "UPDATE handoff_events SET payload_digest = ? WHERE event_id = ?",
                (bad_digest, receipt.ack_event_id),
            )
            conn.commit()

        store2 = self._open_store()
        svc2 = mod.OfflineHandoffService(store2, clock)
        with self.assertRaises(mod.ConsistencyError):
            svc2.ack_handoff(ctx_b, handoff_id=created.handoff_id, origin_comment_id=created.comment_id)
        with self.assertRaises(mod.ConsistencyError):
            svc2.scan_reminders(ctx_a)
        with self.assertRaises(mod.ConsistencyError):
            svc2.get_handoff(ctx_a, handoff_id=created.handoff_id)

    def test_19_nonowner_c_to_eligible_b_separate_from_owner_a_to_self_and_strict_ack_types(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_700_000)

        # (a) Granted non-owner C -> eligible recipient B (separate DB, zero writes).
        db_cb = os.path.join(self._tmp.name, "nonowner_c_to_b.sqlite3")
        s_cb = self._open_store(db_cb)
        self._seed_default_task(s_cb, eligible_recipients=("principal-B", "principal-C"))
        svc_cb = mod.OfflineHandoffService(s_cb, clock)
        snap_cb_before = s_cb.get_task_snapshot(board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID)
        ctx_c_send = self._ctx("principal-C", grants=self._owner_grants())
        with self.assertRaises(mod.AuthorizationError):
            svc_cb.create_handoff(
                ctx_c_send,
                self._sample_payload(request_id="req-c-to-b", recipient_id="principal-B"),
            )
        self.assertEqual(self._table_counts(db_cb), (0, 0, 0))
        self.assertEqual(
            s_cb.get_task_snapshot(board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID),
            snap_cb_before,
        )

        # (b) Owner A -> self ("self" and "principal-A") separately (separate DB, zero writes).
        db_as = os.path.join(self._tmp.name, "owner_a_to_self.sqlite3")
        s_as = self._open_store(db_as)
        self._seed_default_task(s_as, eligible_recipients=("principal-B",))
        svc_as = mod.OfflineHandoffService(s_as, clock)
        snap_as_before = s_as.get_task_snapshot(board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID)
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())
        with self.assertRaises(mod.ValidationError):
            svc_as.create_handoff(ctx_a, self._sample_payload(request_id="req-a-self-kw", recipient_id="self"))
        with self.assertRaises(mod.AuthorizationError):
            svc_as.create_handoff(
                ctx_a, self._sample_payload(request_id="req-a-self-id", recipient_id="principal-A")
            )
        self.assertEqual(self._table_counts(db_as), (0, 0, 0))
        self.assertEqual(
            s_as.get_task_snapshot(board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID),
            snap_as_before,
        )

        # (c) Strict types on first, cold reopened, and duplicate ACK receipt.
        db_types = os.path.join(self._tmp.name, "strict_ack_types.sqlite3")
        s_t1 = self._open_store(db_types)
        self._seed_default_task(s_t1)
        svc_t1 = mod.OfflineHandoffService(s_t1, clock)
        ctx_b = self._ctx("principal-B", grants=self._ack_grants())
        created = svc_t1.create_handoff(ctx_a, self._sample_payload(request_id="req-strict-ack"))
        clock.advance(40)
        first = svc_t1.ack_handoff(ctx_b, handoff_id=created.handoff_id, origin_comment_id=created.comment_id)
        self._assert_strict_ack_receipt(
            first,
            handoff_id=created.handoff_id,
            origin_comment_id=created.comment_id,
            acked_by="principal-B",
            acked_at=1_700_700_040,
            manual_run_id=1,
        )
        s_t1.close()

        s_t2 = self._open_store(db_types)
        svc_t2 = mod.OfflineHandoffService(s_t2, clock)
        cold = svc_t2.get_handoff(ctx_b, handoff_id=created.handoff_id).ack_receipt
        self._assert_strict_ack_receipt(
            cold,
            handoff_id=created.handoff_id,
            origin_comment_id=created.comment_id,
            acked_by="principal-B",
            acked_at=1_700_700_040,
            manual_run_id=1,
        )
        clock.advance(25)
        dup = svc_t2.ack_handoff(ctx_b, handoff_id=created.handoff_id, origin_comment_id=created.comment_id)
        self._assert_strict_ack_receipt(
            dup,
            handoff_id=created.handoff_id,
            origin_comment_id=created.comment_id,
            acked_by="principal-B",
            acked_at=1_700_700_040,
            manual_run_id=1,
        )
        self.assertEqual(cold, first)
        self.assertEqual(dup, first)

    def test_20_manual_heartbeat_requires_explicit_synthetic_inspection_and_no_progress(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_800_000)
        store = self._open_store()
        self._seed_default_task(store)
        svc = mod.OfflineHandoffService(store, clock)
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())
        ctx_b = self._ctx("principal-B", grants=self._owner_grants() | self._ack_grants())

        created = svc.create_handoff(ctx_a, self._sample_payload(request_id="req-hb-inspect"))

        # Manual heartbeat WITHOUT explicit synthetic inspection must fail with no writes.
        with self.assertRaises(mod.ValidationError):
            svc.record_manual_heartbeat(ctx_a, note="uninspected")
        snap0 = store.get_task_snapshot(board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID)
        self.assertEqual(snap0.manual_heartbeat_count, 0)
        self.assertIsNone(snap0.last_manual_heartbeat_at)
        self.assertEqual(snap0.progress_seq, 0)
        self.assertIsNone(snap0.last_progress_at)

        # Non-owner inspection rejected without state change.
        with self.assertRaises(mod.AuthorizationError):
            svc.inspect_task_for_heartbeat(ctx_b, summary="non-owner check")

        # Explicit synthetic inspection is read-only and does not record heartbeat or progress.
        clock.advance(30)
        insp = svc.inspect_task_for_heartbeat(ctx_a, summary="verified task waiting on B")
        self.assertIsInstance(insp, mod.SyntheticInspection)
        self.assertEqual(insp.inspector_id, "principal-A")
        self.assertEqual(insp.inspected_at, 1_700_800_030)
        snap_insp = store.get_task_snapshot(board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID)
        self.assertEqual(snap_insp.manual_heartbeat_count, 0)
        self.assertEqual(snap_insp.progress_seq, 0)

        # Forged/mismatched inspection (wrong run or future timestamp) rejected with no writes.
        bad_run_insp = mod.SyntheticInspection(
            inspector_id="principal-A",
            scope=mod.Scope(board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID, manual_run_id=2),
            inspected_at=1_700_800_030,
            summary="wrong run",
            task_status="in_progress",
            progress_seq=0,
        )
        with self.assertRaises(mod.StaleRunError):
            svc.record_manual_heartbeat(ctx_a, inspection=bad_run_insp, note="bad run")
        future_insp = mod.SyntheticInspection(
            inspector_id="principal-A",
            scope=ctx_a.scope,
            inspected_at=1_700_800_999,
            summary="future",
            task_status="in_progress",
            progress_seq=0,
        )
        with self.assertRaises(mod.ValidationError):
            svc.record_manual_heartbeat(ctx_a, inspection=future_insp, note="future")
        self.assertEqual(
            store.get_task_snapshot(board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID).manual_heartbeat_count,
            0,
        )

        # Valid inspected manual heartbeat records liveness ONLY: no progress, no ACK.
        hb = svc.record_manual_heartbeat(ctx_a, inspection=insp, note="alive after check")
        self.assertTrue(hb.recorded)
        self.assertFalse(hb.advances_progress)
        self.assertFalse(hb.implies_ack)
        self.assertEqual(hb.heartbeat_count, 1)
        self.assertEqual(hb.progress_seq, 0)
        self.assertIsNone(hb.last_progress_at)
        self.assertFalse(svc.get_handoff(ctx_a, handoff_id=created.handoff_id).acked)

        # Novel progress advances progress_seq; stale pre-progress inspection then rejected.
        clock.advance(20)
        p1 = svc.record_progress(ctx_a, evidence="step-1")
        self.assertTrue(p1.advanced)
        self.assertEqual(p1.progress_seq, 1)
        with self.assertRaises(mod.ValidationError):
            svc.record_manual_heartbeat(ctx_a, inspection=insp, note="stale inspection")
        # Duplicate progress and valid B ACK never advance progress.
        clock.advance(20)
        p_dup = svc.record_progress(ctx_a, evidence="step-1")
        self.assertFalse(p_dup.advanced)
        self.assertTrue(p_dup.duplicate)
        svc.ack_handoff(ctx_b, handoff_id=created.handoff_id, origin_comment_id=created.comment_id)
        snap_end = store.get_task_snapshot(board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID)
        self.assertEqual(snap_end.progress_seq, 1)
        self.assertEqual(snap_end.last_progress_at, 1_700_800_050)
        self.assertEqual(snap_end.manual_heartbeat_count, 1)

    def test_21_manual_heartbeat_requires_issued_inspection_provenance(self) -> None:
        mod = self._require_handoff()
        clock = mod.SyntheticClock(1_700_900_000)
        store = self._open_store()
        self._seed_default_task(store)
        svc = mod.OfflineHandoffService(store, clock)
        ctx_a = self._ctx("principal-A", grants=self._owner_grants())

        created = svc.create_handoff(
            ctx_a, self._sample_payload(request_id="req-hb-provenance")
        )
        snap_initial = store.get_task_snapshot(
            board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID
        )
        counts_initial = self._table_counts(self.db_path)

        # Before any inspection, a caller-constructed matching SyntheticInspection
        # with valid actor, scope, clock, status, and progress_seq must be refused
        # without mutating persisted state.
        forged_insp = mod.SyntheticInspection(
            inspector_id="principal-A",
            scope=ctx_a.scope,
            inspected_at=clock.now(),
            summary="forged inspection matching current task state",
            task_status=snap_initial.status,
            progress_seq=snap_initial.progress_seq,
        )
        with self.assertRaises(mod.ValidationError):
            svc.record_manual_heartbeat(
                ctx_a, inspection=forged_insp, note="forged before inspect"
            )
        snap_after_forged = store.get_task_snapshot(
            board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID
        )
        self.assertEqual(snap_after_forged, snap_initial)
        self.assertEqual(snap_after_forged.manual_heartbeat_count, 0)
        self.assertIsNone(snap_after_forged.last_manual_heartbeat_at)
        self.assertEqual(snap_after_forged.progress_seq, 0)
        self.assertIsNone(snap_after_forged.last_progress_at)
        self.assertEqual(self._table_counts(self.db_path), counts_initial)
        self.assertFalse(svc.get_handoff(ctx_a, handoff_id=created.handoff_id).acked)

        # Genuinely issued inspection is read-only and enables liveness-only heartbeat.
        clock.advance(30)
        issued_insp = svc.inspect_task_for_heartbeat(
            ctx_a, summary="genuine owner inspection"
        )
        self.assertEqual(
            store.get_task_snapshot(
                board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID
            ),
            snap_initial,
        )

        # A freshly constructed copy with identical fields is still refused.
        cloned_insp = mod.SyntheticInspection(
            inspector_id=issued_insp.inspector_id,
            scope=issued_insp.scope,
            inspected_at=issued_insp.inspected_at,
            summary=issued_insp.summary,
            task_status=issued_insp.task_status,
            progress_seq=issued_insp.progress_seq,
        )
        with self.assertRaises(mod.ValidationError):
            svc.record_manual_heartbeat(
                ctx_a, inspection=cloned_insp, note="cloned after inspect"
            )
        self.assertEqual(
            store.get_task_snapshot(
                board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID
            ),
            snap_initial,
        )

        # Genuinely issued inspection succeeds: liveness only (no progress, no ACK).
        clock.advance(15)
        hb = svc.record_manual_heartbeat(
            ctx_a, inspection=issued_insp, note="alive after genuine inspection"
        )
        self.assertTrue(hb.recorded)
        self.assertEqual(hb.recorded_at, 1_700_900_045)
        self.assertEqual(hb.inspected_at, 1_700_900_030)
        self.assertEqual(hb.heartbeat_count, 1)
        self.assertEqual(hb.progress_seq, 0)
        self.assertIsNone(hb.last_progress_at)
        self.assertFalse(hb.advances_progress)
        self.assertFalse(hb.implies_ack)

        snap_after_hb = store.get_task_snapshot(
            board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID
        )
        self.assertEqual(snap_after_hb.manual_heartbeat_count, 1)
        self.assertEqual(snap_after_hb.last_manual_heartbeat_at, 1_700_900_045)
        self.assertEqual(snap_after_hb.progress_seq, 0)
        self.assertIsNone(snap_after_hb.last_progress_at)
        self.assertEqual(snap_after_hb.owner_id, snap_initial.owner_id)
        self.assertEqual(snap_after_hb.status, snap_initial.status)
        self.assertEqual(snap_after_hb.claim_token, snap_initial.claim_token)
        self.assertEqual(self._table_counts(self.db_path), counts_initial)
        self.assertFalse(svc.get_handoff(ctx_a, handoff_id=created.handoff_id).acked)

        # Genuine inspection made stale by novel progress must be refused with unchanged state.
        clock.advance(20)
        p1 = svc.record_progress(ctx_a, evidence="checkpoint-0001-1")
        self.assertTrue(p1.advanced)
        self.assertEqual(p1.progress_seq, 1)
        self.assertEqual(p1.last_progress_at, 1_700_900_065)

        snap_after_progress = store.get_task_snapshot(
            board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID
        )
        self.assertEqual(snap_after_progress.progress_seq, 1)
        self.assertEqual(snap_after_progress.last_progress_at, 1_700_900_065)
        self.assertEqual(snap_after_progress.manual_heartbeat_count, 1)
        self.assertEqual(snap_after_progress.last_manual_heartbeat_at, 1_700_900_045)

        clock.advance(10)
        with self.assertRaises(mod.ValidationError):
            svc.record_manual_heartbeat(
                ctx_a, inspection=issued_insp, note="stale genuine inspection"
            )
        snap_after_stale = store.get_task_snapshot(
            board_id=BOARD_ID, tenant_id=TENANT_ID, task_id=TASK_ID
        )
        self.assertEqual(snap_after_stale, snap_after_progress)
        self.assertEqual(self._table_counts(self.db_path), counts_initial)
        self.assertFalse(svc.get_handoff(ctx_a, handoff_id=created.handoff_id).acked)


if __name__ == "__main__":
    unittest.main()
