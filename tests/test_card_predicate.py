"""Synthetic in-memory unit tests for pure manual-run card watchdog predicate."""
from __future__ import annotations

import math
import unittest

import card_predicate as cp


BASE_TS = 1_700_000_000
DEFAULT_SCOPES = frozenset({cp.ApprovedBoardScope(board_identity="personal", tenant=None)})


def make_task(**overrides):
    data = {
        "id": "t_4a1b2c01",
        "status": "running",
        "assignee": "rory",
        "tenant": None,
        "current_run_id": 241,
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
        "id": 241,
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


def make_comment(comment_id: int, body: str, *, created_at: int, author: str = "rory", task_id: str = "t_4a1b2c01", created_at_ns=None):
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


class TestCardPredicateThresholdsAndSource(unittest.TestCase):
    def test_valid_sourceless_cold_stale_is_eligible_at_900s(self):
        snapshot = make_snapshot()
        decision = cp.evaluate_card_predicate(
            snapshot,
            now_ts=BASE_TS + 900,
            approved_scopes=DEFAULT_SCOPES,
        )
        self.assertTrue(decision.eligible)
        self.assertEqual(decision.reason, "eligible_stale")
        self.assertEqual(decision.anchor_ts, BASE_TS)
        self.assertEqual(decision.quiet_seconds, 900.0)
        self.assertIsNone(decision.wait_kind)
        expected_episode = cp.EpisodeIdentity(
            board_identity="personal",
            tenant=None,
            task_id="t_4a1b2c01",
            run_id=241,
            run_started_at=BASE_TS,
            owner="rory",
            last_novel_progress_comment_id=0,
        )
        self.assertEqual(decision.episode, expected_episode)

    def test_source_missing_and_slack_a2a_cli_are_equivalent(self):
        decisions = []
        for src in (None, "", "slack", "a2a", "cli"):
            snap = make_snapshot(
                task=make_task(source=src),
                runs=(make_run(source=src),),
            )
            decisions.append(
                cp.evaluate_card_predicate(
                    snap,
                    now_ts=BASE_TS + 900,
                    approved_scopes=DEFAULT_SCOPES,
                )
            )
        first = decisions[0]
        self.assertTrue(first.eligible)
        for other in decisions[1:]:
            self.assertEqual(other, first)
            self.assertEqual(other.episode.key, first.episode.key)

    def test_cold_threshold_boundaries_600_899_900_1200(self):
        snap = make_snapshot()
        for offset in (0, 600, 899, 899.9):
            with self.subTest(offset=offset):
                res = cp.evaluate_card_predicate(
                    snap,
                    now_ts=BASE_TS + offset,
                    approved_scopes=DEFAULT_SCOPES,
                )
                self.assertFalse(res.eligible)
                self.assertEqual(res.reason, "healthy_within_threshold")
                self.assertIsNone(res.episode)
                self.assertEqual(res.anchor_ts, BASE_TS)

        ep_900 = cp.evaluate_card_predicate(
            snap, now_ts=BASE_TS + 900, approved_scopes=DEFAULT_SCOPES
        )
        ep_1200 = cp.evaluate_card_predicate(
            snap, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES
        )
        self.assertTrue(ep_900.eligible)
        self.assertTrue(ep_1200.eligible)
        self.assertEqual(ep_900.episode, ep_1200.episode)
        self.assertEqual(ep_900.episode.key, ep_1200.episode.key)

    def test_expiry_alone_is_irrelevant(self):
        # Healthy card with expired claim stays healthy.
        healthy_expired = make_snapshot(task=make_task(claim_expires_at=BASE_TS + 100))
        res_healthy = cp.evaluate_card_predicate(
            healthy_expired, now_ts=BASE_TS + 600, approved_scopes=DEFAULT_SCOPES
        )
        self.assertFalse(res_healthy.eligible)
        self.assertEqual(res_healthy.reason, "healthy_within_threshold")

        # Stale card with expired, boundary, future, or None claim_expires_at is identically eligible.
        episodes = []
        for exp in (None, BASE_TS - 10, BASE_TS + 900, BASE_TS + 9999):
            snap = make_snapshot(task=make_task(claim_expires_at=exp))
            res = cp.evaluate_card_predicate(
                snap, now_ts=BASE_TS + 900, approved_scopes=DEFAULT_SCOPES
            )
            self.assertTrue(res.eligible)
            episodes.append(res.episode)
        self.assertEqual(len(set(episodes)), 1)


class TestEvidenceContractAndProgress(unittest.TestCase):
    def test_novel_progress_resets_clock_and_rearms_episode(self):
        comments = (
            make_comment(10, "[manual-progress run=241] implemented card_predicate.py", created_at=BASE_TS + 500),
        )
        snap = make_snapshot(comments=comments)

        for offset in (1100, 1399):
            res = cp.evaluate_card_predicate(snap, now_ts=BASE_TS + offset, approved_scopes=DEFAULT_SCOPES)
            self.assertFalse(res.eligible)
            self.assertEqual(res.reason, "healthy_within_threshold")
            self.assertEqual(res.anchor_ts, BASE_TS + 500)

        res_900 = cp.evaluate_card_predicate(snap, now_ts=BASE_TS + 1400, approved_scopes=DEFAULT_SCOPES)
        res_1200 = cp.evaluate_card_predicate(snap, now_ts=BASE_TS + 1700, approved_scopes=DEFAULT_SCOPES)
        self.assertTrue(res_900.eligible)
        self.assertTrue(res_1200.eligible)
        self.assertEqual(res_900.episode.last_novel_progress_comment_id, 10)
        self.assertEqual(res_900.episode, res_1200.episode)

    def test_opaque_nonblank_safe_progress_payload_earns_credit_and_dedups_whitespace(self):
        # Explicit current-owner/current-run non-blank safe payload is opaque and earns credit
        # without requiring artifact/verb/outcome prose patterns.
        first = make_comment(10, "[manual-progress run=241] checkpoint alpha", created_at=BASE_TS + 200)
        snap_first = make_snapshot(comments=(first,))

        res_healthy = cp.evaluate_card_predicate(snap_first, now_ts=BASE_TS + 1099, approved_scopes=DEFAULT_SCOPES)
        self.assertFalse(res_healthy.eligible)
        self.assertEqual(res_healthy.reason, "healthy_within_threshold")
        self.assertEqual(res_healthy.anchor_ts, BASE_TS + 200)

        baseline = cp.evaluate_card_predicate(snap_first, now_ts=BASE_TS + 1100, approved_scopes=DEFAULT_SCOPES)
        self.assertTrue(baseline.eligible)
        self.assertEqual(baseline.anchor_ts, BASE_TS + 200)
        self.assertEqual(baseline.episode.last_novel_progress_comment_id, 10)

        # Equivalent replay (NFKC, casefold, whitespace differences) does not refresh clock or episode.
        replays = (
            "checkpoint alpha",
            "CHECKPOINT   ALPHA",
            "  checkpoint\t\nalpha ",
            "ｃｈｅｃｋｐｏｉｎｔ ａｌｐｈａ",
        )
        for replay in replays:
            with self.subTest(replay=replay):
                snap_replay = make_snapshot(
                    comments=(
                        first,
                        make_comment(11, f"[manual-progress run=241] {replay}", created_at=BASE_TS + 900),
                    )
                )
                res_replay = cp.evaluate_card_predicate(snap_replay, now_ts=BASE_TS + 1100, approved_scopes=DEFAULT_SCOPES)
                self.assertTrue(res_replay.eligible)
                self.assertEqual(res_replay.anchor_ts, BASE_TS + 200)
                self.assertEqual(res_replay.episode.last_novel_progress_comment_id, 10)
                self.assertEqual(res_replay.episode.key, baseline.episode.key)

        # Changed opaque payload earns credit, refreshes clock, and rearms a distinct episode.
        for changed in ("checkpoint beta", "checkpoint alpha!", "調査メモを更新"):
            with self.subTest(changed=changed):
                snap_changed = make_snapshot(
                    comments=(
                        first,
                        make_comment(12, f"[manual-progress run=241] {changed}", created_at=BASE_TS + 900),
                    )
                )
                res_changed_healthy = cp.evaluate_card_predicate(
                    snap_changed, now_ts=BASE_TS + 1799, approved_scopes=DEFAULT_SCOPES
                )
                self.assertFalse(res_changed_healthy.eligible)
                self.assertEqual(res_changed_healthy.reason, "healthy_within_threshold")
                self.assertEqual(res_changed_healthy.anchor_ts, BASE_TS + 900)

                res_changed_due = cp.evaluate_card_predicate(
                    snap_changed, now_ts=BASE_TS + 1800, approved_scopes=DEFAULT_SCOPES
                )
                self.assertTrue(res_changed_due.eligible)
                self.assertEqual(res_changed_due.anchor_ts, BASE_TS + 900)
                self.assertEqual(res_changed_due.episode.last_novel_progress_comment_id, 12)
                self.assertNotEqual(res_changed_due.episode.key, baseline.episode.key)

        # Direct normalize_progress_evidence boundary checks.
        self.assertEqual(cp.normalize_progress_evidence("  Step\t１\nDone "), "step 1 done")
        self.assertIsNone(cp.normalize_progress_evidence(""))
        self.assertIsNone(cp.normalize_progress_evidence("  \t\n\u3000 "))
        self.assertIsNone(cp.normalize_progress_evidence("ok\x00bad"))
        self.assertIsNone(cp.normalize_progress_evidence("ok\x1b[31m"))
        self.assertIsNone(cp.normalize_progress_evidence("ok [manual-wait run=241 hold]"))
        self.assertIsNone(cp.normalize_progress_evidence(None))  # type: ignore[arg-type]

    def test_replay_dedup_across_whole_run_including_nfkc_casefold_and_japanese(self):
        comments = (
            make_comment(10, "[manual-progress run=241] カード述語を実装しテスト12件通過", created_at=BASE_TS + 200),
            make_comment(11, "[manual-progress run=241] wrote tests/test_card_predicate.py", created_at=BASE_TS + 500),
            # Half-width katakana + full-width digits + whitespace NFKC replay of comment 10 across whole run.
            make_comment(12, "[manual-progress run=241]   ｶｰﾄﾞ述語を実装しﾃｽﾄ１２件通過\t ", created_at=BASE_TS + 1100),
            # Casefold + whitespace replay of comment 11.
            make_comment(13, "[manual-progress run=241] WROTE\n  tests/test_card_predicate.py ", created_at=BASE_TS + 1300),
        )
        snap = make_snapshot(comments=comments)

        # Anchor must remain comment 11 (+500); replays 12 and 13 must not reset.
        res_due = cp.evaluate_card_predicate(snap, now_ts=BASE_TS + 1400, approved_scopes=DEFAULT_SCOPES)
        self.assertTrue(res_due.eligible)
        self.assertEqual(res_due.anchor_ts, BASE_TS + 500)
        self.assertEqual(res_due.episode.last_novel_progress_comment_id, 11)

    def test_ordinary_comments_heartbeats_wrong_owner_run_and_unsafe_markers_do_not_credit(self):
        non_credit_bodies = [
            "ordinary comment without marker",
            "built binary.out",
            "still running",
            "[manual-heartbeat run=241] alive",
            "[manual-reminder run=241] check",
            "[manual-progress run=241]    ",
            "[manual-progress run=241]\n\t\u3000",
            "[manual-progress run=241] [manual-heartbeat run=241] alive",
            "[manual-progress run=241] [manual-reminder run=241] check",
            "[manual-progress run=241] wrote file\x00bad",
            "[manual-progress run=241] wrote file\x07bell",
            "[manual-progress run=241] \x1b[31mcolored",
            "note: [manual-progress run=241] unanchored checkpoint",
            "[manual-progress run=999] wrong run checkpoint",
        ]
        comments = []
        for idx, body in enumerate(non_credit_bodies, start=1):
            comments.append(make_comment(idx, body, created_at=BASE_TS + 10 * idx))
        # Also include a non-owner progress comment.
        comments.append(
            make_comment(
                len(comments) + 1,
                "[manual-progress run=241] non-owner checkpoint",
                created_at=BASE_TS + 800,
                author="other_agent",
            )
        )
        snap = make_snapshot(comments=comments)
        res = cp.evaluate_card_predicate(snap, now_ts=BASE_TS + 900, approved_scopes=DEFAULT_SCOPES)
        self.assertTrue(res.eligible)
        self.assertEqual(res.anchor_ts, BASE_TS)
        self.assertEqual(res.episode.last_novel_progress_comment_id, 0)

    def test_callback_progress_vs_lost_callback(self):
        # Callback landed and owner recorded explicit progress marker -> healthy at +1000, stale again at +1700.
        with_callback = make_snapshot(
            comments=(
                make_comment(
                    42,
                    "[manual-progress run=241] callback completed: generated report.json (sha256 deadbeef)",
                    created_at=BASE_TS + 800,
                ),
            )
        )
        res_healthy = cp.evaluate_card_predicate(with_callback, now_ts=BASE_TS + 1000, approved_scopes=DEFAULT_SCOPES)
        self.assertFalse(res_healthy.eligible)
        self.assertEqual(res_healthy.reason, "healthy_within_threshold")

        res_rearmed = cp.evaluate_card_predicate(with_callback, now_ts=BASE_TS + 1700, approved_scopes=DEFAULT_SCOPES)
        self.assertTrue(res_rearmed.eligible)
        self.assertEqual(res_rearmed.episode.last_novel_progress_comment_id, 42)

        # Lost callback (only heartbeat marker / ordinary comment) -> due at +900 with comment ID 0.
        lost_callback = make_snapshot(
            comments=(
                make_comment(43, "[manual-heartbeat run=241] alive", created_at=BASE_TS + 700),
                make_comment(44, "still running", created_at=BASE_TS + 800),
            )
        )
        res_lost = cp.evaluate_card_predicate(lost_callback, now_ts=BASE_TS + 900, approved_scopes=DEFAULT_SCOPES)
        self.assertTrue(res_lost.eligible)
        self.assertEqual(res_lost.episode.last_novel_progress_comment_id, 0)


class TestPreStartSameSecondAndWaitDominance(unittest.TestCase):
    def test_pre_start_comments_ignored_including_hold_and_progress(self):
        comments = (
            make_comment(1, "[manual-wait run=241 hold] pre-start stale hold", created_at=BASE_TS - 10),
            make_comment(2, "[manual-progress run=241] pre-start artifact.bin", created_at=BASE_TS - 1),
        )
        snap = make_snapshot(comments=comments)
        res = cp.evaluate_card_predicate(snap, now_ts=BASE_TS + 900, approved_scopes=DEFAULT_SCOPES)
        self.assertTrue(res.eligible)
        self.assertEqual(res.anchor_ts, BASE_TS)
        self.assertEqual(res.episode.last_novel_progress_comment_id, 0)

    def test_same_start_second_without_ordering_proof(self):
        # Progress at created_at == started_at without ordering proof cannot reset or pollute dedup.
        snap_prog = make_snapshot(
            comments=(
                make_comment(10, "[manual-progress run=241] built binary.out", created_at=BASE_TS),
            )
        )
        res_prog = cp.evaluate_card_predicate(snap_prog, now_ts=BASE_TS + 900, approved_scopes=DEFAULT_SCOPES)
        self.assertTrue(res_prog.eligible)
        self.assertEqual(res_prog.episode.last_novel_progress_comment_id, 0)

        # Same payload strictly after start still counts as novel because unproved same-second was ignored.
        snap_prog_later = make_snapshot(
            comments=(
                make_comment(10, "[manual-progress run=241] built binary.out", created_at=BASE_TS),
                make_comment(11, "[manual-progress run=241] built binary.out", created_at=BASE_TS + 300),
            )
        )
        res_later = cp.evaluate_card_predicate(snap_prog_later, now_ts=BASE_TS + 1199, approved_scopes=DEFAULT_SCOPES)
        self.assertFalse(res_later.eligible)
        self.assertEqual(res_later.anchor_ts, BASE_TS + 300)

        # Ambiguous hold at created_at == started_at suppresses; same-second release without proof cannot clear it.
        snap_ambig_hold = make_snapshot(
            comments=(
                make_comment(10, "[manual-wait run=241 hold] ambiguous boundary hold", created_at=BASE_TS),
                make_comment(11, "[manual-release run=241] same-second release", created_at=BASE_TS),
            )
        )
        res_hold = cp.evaluate_card_predicate(snap_ambig_hold, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES)
        self.assertFalse(res_hold.eligible)
        self.assertEqual(res_hold.reason, "waiting_ambiguous_hold")
        self.assertEqual(res_hold.wait_kind, "ambiguous_hold")

        # Strictly post-start release clears the ambiguous hold without counting as progress.
        snap_released = make_snapshot(
            comments=(
                make_comment(10, "[manual-wait run=241 hold] ambiguous boundary hold", created_at=BASE_TS),
                make_comment(12, "[manual-release run=241] post-start release", created_at=BASE_TS + 1),
            )
        )
        res_rel = cp.evaluate_card_predicate(snap_released, now_ts=BASE_TS + 900, approved_scopes=DEFAULT_SCOPES)
        self.assertTrue(res_rel.eligible)
        self.assertEqual(res_rel.episode.last_novel_progress_comment_id, 0)

    def test_same_start_second_with_subsecond_ordering_proof(self):
        run_ns = BASE_TS * 1_000_000_000 + 500_000_000
        # Sub-second pre-start hold is proven pre-start and ignored; sub-second post-start progress counts.
        snap = make_snapshot(
            runs=(make_run(started_at_ns=run_ns),),
            comments=(
                make_comment(
                    10,
                    "[manual-wait run=241 hold] proven pre-start",
                    created_at=BASE_TS,
                    created_at_ns=run_ns - 100,
                ),
                make_comment(
                    11,
                    "[manual-progress run=241] proven post-start artifact.md",
                    created_at=BASE_TS,
                    created_at_ns=run_ns + 100,
                ),
            ),
        )
        res = cp.evaluate_card_predicate(snap, now_ts=BASE_TS + 900, approved_scopes=DEFAULT_SCOPES)
        self.assertTrue(res.eligible)
        self.assertEqual(res.episode.last_novel_progress_comment_id, 11)

    def test_hold_and_approval_dominate_later_progress_until_owner_release(self):
        for wait_kind in ("hold", "approval"):
            with self.subTest(wait_kind=wait_kind):
                comments = (
                    make_comment(10, f"[manual-wait run=241 {wait_kind}] awaiting review", created_at=BASE_TS + 100),
                    make_comment(11, "[manual-progress run=241] drafted patch v2", created_at=BASE_TS + 200),
                    # Non-owner release and wrong-run release must not clear wait.
                    make_comment(12, "[manual-release run=241]", created_at=BASE_TS + 300, author="someone_else"),
                    make_comment(13, "[manual-release run=999]", created_at=BASE_TS + 350),
                )
                snap = make_snapshot(comments=comments)
                res_suppressed = cp.evaluate_card_predicate(
                    snap, now_ts=BASE_TS + 2000, approved_scopes=DEFAULT_SCOPES
                )
                self.assertFalse(res_suppressed.eligible)
                self.assertEqual(res_suppressed.reason, f"waiting_{wait_kind}")
                self.assertEqual(res_suppressed.wait_kind, wait_kind)
                self.assertIsNone(res_suppressed.episode)

                # Valid owner release clears wait; anchor reflects progress 11 (+200), not release (+1050).
                released_snap = make_snapshot(
                    comments=comments + (make_comment(14, "[manual-release run=241] resumed", created_at=BASE_TS + 1050),)
                )
                res_still_healthy = cp.evaluate_card_predicate(
                    released_snap, now_ts=BASE_TS + 1099, approved_scopes=DEFAULT_SCOPES
                )
                self.assertFalse(res_still_healthy.eligible)
                self.assertEqual(res_still_healthy.reason, "healthy_within_threshold")

                res_due = cp.evaluate_card_predicate(
                    released_snap, now_ts=BASE_TS + 1100, approved_scopes=DEFAULT_SCOPES
                )
                self.assertTrue(res_due.eligible)
                self.assertEqual(res_due.anchor_ts, BASE_TS + 200)
                self.assertEqual(res_due.episode.last_novel_progress_comment_id, 11)

    def test_release_alone_never_counts_as_progress_or_rearms(self):
        baseline = cp.evaluate_card_predicate(
            make_snapshot(), now_ts=BASE_TS + 900, approved_scopes=DEFAULT_SCOPES
        )
        snap = make_snapshot(
            comments=(
                make_comment(10, "[manual-wait run=241 hold] pause", created_at=BASE_TS + 200),
                make_comment(11, "[manual-release run=241] resume", created_at=BASE_TS + 950),
                make_comment(12, "[manual-release run=241] duplicate release", created_at=BASE_TS + 1000),
            )
        )
        res = cp.evaluate_card_predicate(snap, now_ts=BASE_TS + 1000, approved_scopes=DEFAULT_SCOPES)
        self.assertTrue(res.eligible)
        self.assertEqual(res.anchor_ts, BASE_TS)
        self.assertEqual(res.episode, baseline.episode)
        self.assertEqual(res.episode.key, baseline.episode.key)

    def test_malformed_owner_wait_marker_suppresses_as_ambiguous_hold(self):
        snap = make_snapshot(
            comments=(
                make_comment(10, "[manual-wait run=241 unknown_reason]", created_at=BASE_TS + 100),
            )
        )
        res = cp.evaluate_card_predicate(snap, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES)
        self.assertFalse(res.eligible)
        self.assertEqual(res.reason, "waiting_ambiguous_hold")
        self.assertEqual(res.wait_kind, "ambiguous_hold")


class TestStructuralControlsAndFailClosed(unittest.TestCase):
    def test_approved_board_and_tenant_enforcement(self):
        # Unapproved board identity.
        res_board = cp.evaluate_card_predicate(
            make_snapshot(board_identity="other_board"),
            now_ts=BASE_TS + 900,
            approved_scopes=DEFAULT_SCOPES,
        )
        self.assertFalse(res_board.eligible)
        self.assertEqual(res_board.reason, "unapproved_board_or_tenant")

        # Unapproved tenant.
        res_tenant = cp.evaluate_card_predicate(
            make_snapshot(tenant="team-a"),
            now_ts=BASE_TS + 900,
            approved_scopes=DEFAULT_SCOPES,
        )
        self.assertFalse(res_tenant.eligible)
        self.assertEqual(res_tenant.reason, "unapproved_board_or_tenant")

        # Approved non-None tenant succeeds and enters EpisodeIdentity.
        tenant_scopes = frozenset({cp.ApprovedBoardScope(board_identity="personal", tenant="team-a")})
        res_ok = cp.evaluate_card_predicate(
            make_snapshot(tenant="team-a"),
            now_ts=BASE_TS + 900,
            approved_scopes=tenant_scopes,
        )
        self.assertTrue(res_ok.eligible)
        self.assertEqual(res_ok.episode.tenant, "team-a")

        # Task tenant mismatch fails closed.
        res_mismatch = cp.evaluate_card_predicate(
            make_snapshot(tenant="team-a", task=make_task(tenant="team-b")),
            now_ts=BASE_TS + 900,
            approved_scopes=tenant_scopes,
        )
        self.assertFalse(res_mismatch.eligible)
        self.assertEqual(res_mismatch.reason, "tenant_mismatch")

        # Archived board fails closed.
        res_archived = cp.evaluate_card_predicate(
            make_snapshot(board_archived=True),
            now_ts=BASE_TS + 900,
            approved_scopes=DEFAULT_SCOPES,
        )
        self.assertFalse(res_archived.eligible)
        self.assertEqual(res_archived.reason, "board_archived")

    def test_task_and_run_disqualifiers(self):
        cases = [
            ("task_not_running", make_snapshot(task=make_task(status="queued"))),
            ("claim_lock_mismatch", make_snapshot(task=make_task(claim_lock="auto:rory"))),
            ("claim_lock_mismatch", make_snapshot(task=make_task(claim_lock="manual:other"))),
            ("claim_lock_mismatch", make_snapshot(runs=(make_run(claim_lock="manual:other"),))),
            ("run_profile_mismatch", make_snapshot(runs=(make_run(profile="other"),))),
            ("worker_pid_present", make_snapshot(task=make_task(worker_pid=12345))),
            ("worker_pid_present", make_snapshot(runs=(make_run(worker_pid=12345),))),
            ("task_scheduled", make_snapshot(task=make_task(scheduled_until=BASE_TS + 3600))),
            ("goal_mode_enabled", make_snapshot(task=make_task(goal_mode=True))),
            ("goal_mode_enabled", make_snapshot(task=make_task(goal_mode=1))),
            ("workflow_managed", make_snapshot(task=make_task(workflow_template_id="wf_daily"))),
            ("unsatisfied_parents", make_snapshot(unsatisfied_parents=("t_aaaa1111",))),
            ("run_ended_or_outcome", make_snapshot(runs=(make_run(ended_at=BASE_TS + 50),))),
            ("run_ended_or_outcome", make_snapshot(runs=(make_run(outcome="completed"),))),
            ("run_not_running", make_snapshot(runs=(make_run(status="paused"),))),
            ("current_run_mismatch", make_snapshot(task=make_task(current_run_id=999))),
            (
                "multiple_open_runs",
                make_snapshot(
                    runs=(
                        make_run(id=241),
                        make_run(id=242, started_at=BASE_TS + 10),
                    )
                ),
            ),
            (
                "multiple_open_runs",
                make_snapshot(
                    runs=(
                        make_run(id=241),
                        make_run(id=240, status="queued", ended_at=None, outcome=None, started_at=BASE_TS - 100),
                    )
                ),
            ),
        ]
        for expected_reason, snap in cases:
            with self.subTest(expected_reason=expected_reason):
                res = cp.evaluate_card_predicate(
                    snap, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES
                )
                self.assertFalse(res.eligible)
                self.assertEqual(res.reason, expected_reason)
                self.assertIsNone(res.episode)

    def test_historical_closed_run_alongside_sole_open_run_is_allowed(self):
        snap = make_snapshot(
            runs=(
                make_run(
                    id=240,
                    status="done",
                    started_at=BASE_TS - 5000,
                    ended_at=BASE_TS - 4000,
                    outcome="completed",
                ),
                make_run(id=241, status="running", started_at=BASE_TS),
            )
        )
        res = cp.evaluate_card_predicate(snap, now_ts=BASE_TS + 900, approved_scopes=DEFAULT_SCOPES)
        self.assertTrue(res.eligible)
        self.assertEqual(res.episode.run_id, 241)

    def test_fail_closed_on_malformed_clock_and_data(self):
        valid_snap = make_snapshot()
        for bad_clock in (None, True, False, 0, -1, float("nan"), float("inf"), "1700000900"):
            with self.subTest(bad_clock=bad_clock):
                res = cp.evaluate_card_predicate(
                    valid_snap, now_ts=bad_clock, approved_scopes=DEFAULT_SCOPES
                )
                self.assertFalse(res.eligible)
                self.assertEqual(res.reason, "invalid_clock")

        # Clock before run start.
        res_before_start = cp.evaluate_card_predicate(
            valid_snap, now_ts=BASE_TS - 1, approved_scopes=DEFAULT_SCOPES
        )
        self.assertFalse(res_before_start.eligible)
        self.assertEqual(res_before_start.reason, "clock_before_run_start")

        # Clock before comment timestamp.
        snap_future_comment = make_snapshot(
            comments=(make_comment(1, "[manual-progress run=241] wrote file.py", created_at=BASE_TS + 1000),)
        )
        res_before_comment = cp.evaluate_card_predicate(
            snap_future_comment, now_ts=BASE_TS + 950, approved_scopes=DEFAULT_SCOPES
        )
        self.assertFalse(res_before_comment.eligible)
        self.assertEqual(res_before_comment.reason, "clock_before_comment")

        # Empty approved scopes.
        res_no_scopes = cp.evaluate_card_predicate(
            valid_snap, now_ts=BASE_TS + 900, approved_scopes=()
        )
        self.assertFalse(res_no_scopes.eligible)
        self.assertEqual(res_no_scopes.reason, "malformed_approved_scopes")

        # Comments out of ID order.
        snap_unordered = make_snapshot(
            comments=(
                make_comment(20, "[manual-progress run=241] step a", created_at=BASE_TS + 10),
                make_comment(10, "[manual-progress run=241] step b", created_at=BASE_TS + 20),
            )
        )
        res_unordered = cp.evaluate_card_predicate(
            snap_unordered, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES
        )
        self.assertFalse(res_unordered.eligible)
        self.assertEqual(res_unordered.reason, "comments_not_ordered")

        # Comments with backwards timestamps.
        snap_backwards_ts = make_snapshot(
            comments=(
                make_comment(10, "[manual-progress run=241] step a", created_at=BASE_TS + 200),
                make_comment(11, "[manual-progress run=241] step b", created_at=BASE_TS + 100),
            )
        )
        res_backwards = cp.evaluate_card_predicate(
            snap_backwards_ts, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES
        )
        self.assertFalse(res_backwards.eligible)
        self.assertEqual(res_backwards.reason, "comments_timestamp_out_of_order")

        # Malformed snapshot variations.
        malformed_snaps = [
            make_snapshot(board_identity="Bad Board!"),
            make_snapshot(task=make_task(id="not_a_task")),
            make_snapshot(task=make_task(assignee="")),
            make_snapshot(runs=()),
            make_snapshot(runs=(make_run(task_id="t_ffffffff"),)),
            make_snapshot(runs=(make_run(started_at=0),)),
            make_snapshot(runs=(make_run(started_at_ns=123),)),
            make_snapshot(comments=(make_comment(1, "hi", created_at=BASE_TS + 10, task_id="t_ffffffff"),)),
            cp.CardSnapshot(
                board_identity="personal",
                tenant=None,
                task=make_task(),
                runs=(make_run(),),
                comments=(),
                unsatisfied_parents="t_aaaa1111",  # raw string instead of sequence
            ),
        ]
        for idx, bad_snap in enumerate(malformed_snaps):
            with self.subTest(malformed_idx=idx):
                res = cp.evaluate_card_predicate(
                    bad_snap, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES
                )
                self.assertFalse(res.eligible)
                self.assertEqual(res.reason, "malformed_snapshot")


class TestOwnerRunChangeAndRestartStability(unittest.TestCase):
    def test_owner_change_changes_episode_and_ignores_prior_owner_markers(self):
        res_rory = cp.evaluate_card_predicate(
            make_snapshot(
                comments=(
                    make_comment(10, "[manual-progress run=241] rory built patch.diff", created_at=BASE_TS + 100, author="rory"),
                )
            ),
            now_ts=BASE_TS + 1000,
            approved_scopes=DEFAULT_SCOPES,
        )
        self.assertTrue(res_rory.eligible)
        self.assertEqual(res_rory.episode.owner, "rory")
        self.assertEqual(res_rory.episode.last_novel_progress_comment_id, 10)

        # Card reassigned to sandra; rory's earlier hold/progress markers no longer apply.
        snap_sandra = make_snapshot(
            task=make_task(assignee="sandra", claim_lock="manual:sandra"),
            runs=(make_run(profile="sandra", claim_lock="manual:sandra"),),
            comments=(
                make_comment(10, "[manual-progress run=241] rory built patch.diff", created_at=BASE_TS + 100, author="rory"),
                make_comment(11, "[manual-wait run=241 hold] rory hold", created_at=BASE_TS + 200, author="rory"),
            ),
        )
        res_sandra = cp.evaluate_card_predicate(
            snap_sandra, now_ts=BASE_TS + 900, approved_scopes=DEFAULT_SCOPES
        )
        self.assertTrue(res_sandra.eligible)
        self.assertEqual(res_sandra.episode.owner, "sandra")
        self.assertEqual(res_sandra.episode.last_novel_progress_comment_id, 0)
        self.assertNotEqual(res_sandra.episode.key, res_rory.episode.key)

    def test_run_change_creates_new_episode_and_ignores_old_run_markers(self):
        run1_res = cp.evaluate_card_predicate(
            make_snapshot(
                comments=(
                    make_comment(10, "[manual-progress run=241] run 241 output.txt", created_at=BASE_TS + 100),
                )
            ),
            now_ts=BASE_TS + 1000,
            approved_scopes=DEFAULT_SCOPES,
        )
        self.assertTrue(run1_res.eligible)

        run2_start = BASE_TS + 2000
        snap_run2 = make_snapshot(
            task=make_task(current_run_id=242),
            runs=(
                make_run(id=241, status="done", started_at=BASE_TS, ended_at=BASE_TS + 1500, outcome="released"),
                make_run(id=242, status="running", started_at=run2_start),
            ),
            comments=(
                make_comment(10, "[manual-progress run=241] run 241 output.txt", created_at=BASE_TS + 100),
                make_comment(11, "[manual-wait run=241 hold] old run hold", created_at=run2_start + 10),
            ),
        )
        run2_res = cp.evaluate_card_predicate(
            snap_run2, now_ts=run2_start + 900, approved_scopes=DEFAULT_SCOPES
        )
        self.assertTrue(run2_res.eligible)
        self.assertEqual(run2_res.episode.run_id, 242)
        self.assertEqual(run2_res.episode.run_started_at, run2_start)
        self.assertEqual(run2_res.episode.last_novel_progress_comment_id, 0)
        self.assertNotEqual(run2_res.episode.key, run1_res.episode.key)

    def test_episode_stability_across_cold_restart_and_noise(self):
        # Before restart: one novel progress at comment 55, evaluated at +1200, source="slack".
        snap_before = make_snapshot(
            task=make_task(source="slack"),
            runs=(make_run(source="slack"),),
            comments=(
                make_comment(55, "[manual-progress run=241] verified diff sha256=abcd1234", created_at=BASE_TS + 300),
            ),
        )
        res_before = cp.evaluate_card_predicate(
            snap_before, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES
        )
        self.assertTrue(res_before.eligible)

        # After cold restart (fresh objects, no watermark, different clock/source, plus heartbeat/replay/release noise).
        snap_after = make_snapshot(
            task=make_task(source=None),
            runs=(make_run(source=None),),
            comments=(
                make_comment(55, "[manual-progress run=241] verified diff sha256=abcd1234", created_at=BASE_TS + 300),
                make_comment(56, "[manual-heartbeat run=241] alive", created_at=BASE_TS + 900),
                make_comment(57, "[manual-progress run=241] VERIFIED   DIFF\nsha256=abcd1234", created_at=BASE_TS + 1000),
                make_comment(58, "[manual-wait run=241 hold] temporary pause", created_at=BASE_TS + 1100),
                make_comment(59, "[manual-release run=241] resumed", created_at=BASE_TS + 1500),
            ),
        )
        res_after = cp.evaluate_card_predicate(
            snap_after, now_ts=BASE_TS + 1800, approved_scopes=DEFAULT_SCOPES
        )
        self.assertTrue(res_after.eligible)
        self.assertEqual(res_after.episode, res_before.episode)
        self.assertEqual(res_after.episode.key, res_before.episode.key)


class TestFailClosedAndNestedMarkerRegressions(unittest.TestCase):
    def _make_run7_snapshot(self, *, comments=(), **overrides):
        task = overrides.pop("task", make_task(current_run_id=7))
        runs = overrides.pop("runs", (make_run(id=7),))
        return make_snapshot(task=task, runs=runs, comments=comments, **overrides)

    def test_fail_closed_trailing_lf_in_ids_owners_and_board_scope(self):
        # Trailing LF in linked task IDs must fail closed (Python $ matches before trailing LF).
        snap_lf_task = make_snapshot(
            task=make_task(id="t_4a1b2c01\n"),
            runs=(make_run(task_id="t_4a1b2c01\n"),),
            comments=(make_comment(1, "[manual-progress run=241] built binary.out", created_at=BASE_TS + 10, task_id="t_4a1b2c01\n"),),
        )
        res_task = cp.evaluate_card_predicate(
            snap_lf_task, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES
        )
        self.assertFalse(res_task.eligible)
        self.assertEqual(res_task.reason, "malformed_snapshot")
        self.assertIsNone(res_task.episode)

        snap_lf_parent = make_snapshot(unsatisfied_parents=("t_aaaa1111\n",))
        res_parent = cp.evaluate_card_predicate(
            snap_lf_parent, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES
        )
        self.assertFalse(res_parent.eligible)
        self.assertEqual(res_parent.reason, "malformed_snapshot")
        self.assertIsNone(res_parent.episode)

        # Matching trailing LF in owner, run profile, and claim locks must fail closed.
        snap_lf_owner = make_snapshot(
            task=make_task(assignee="rory\n", claim_lock="manual:rory\n"),
            runs=(make_run(profile="rory\n", claim_lock="manual:rory\n"),),
        )
        res_owner = cp.evaluate_card_predicate(
            snap_lf_owner, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES
        )
        self.assertFalse(res_owner.eligible)
        self.assertEqual(res_owner.reason, "malformed_snapshot")
        self.assertIsNone(res_owner.episode)

        # Matching trailing LF in board_identity and approved scope must fail closed.
        lf_scopes = frozenset({cp.ApprovedBoardScope(board_identity="personal\n", tenant=None)})
        snap_lf_board = make_snapshot(board_identity="personal\n")
        res_board = cp.evaluate_card_predicate(
            snap_lf_board, now_ts=BASE_TS + 1200, approved_scopes=lf_scopes
        )
        self.assertFalse(res_board.eligible)
        self.assertEqual(res_board.reason, "malformed_approved_scopes")
        self.assertIsNone(res_board.episode)

    def test_fail_closed_historical_run_ended_before_start(self):
        snap = make_snapshot(
            runs=(
                make_run(
                    id=240,
                    status="done",
                    started_at=BASE_TS - 4000,
                    ended_at=BASE_TS - 5000,
                    outcome="completed",
                ),
                make_run(id=241, status="running", started_at=BASE_TS),
            )
        )
        res = cp.evaluate_card_predicate(snap, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES)
        self.assertFalse(res.eligible)
        self.assertEqual(res.reason, "malformed_snapshot")
        self.assertIsNone(res.episode)

    def test_fail_closed_oversized_4500_digit_run_marker_no_exception(self):
        huge_run = "9" * 4500
        cases = (
            ("progress", (make_comment(10, f"[manual-progress run={huge_run}] wrote report.json", created_at=BASE_TS + 100),)),
            ("wait", (make_comment(10, f"[manual-wait run={huge_run} hold] paused", created_at=BASE_TS + 100),)),
            ("malformed_wait", (make_comment(10, f"[manual-wait run={huge_run} badkind]", created_at=BASE_TS + 100),)),
            ("release", (make_comment(10, f"[manual-release run={huge_run}] resumed", created_at=BASE_TS + 100),)),
            (
                "release_after_hold",
                (
                    make_comment(10, "[manual-wait run=7 hold] paused", created_at=BASE_TS + 100),
                    make_comment(11, f"[manual-release run={huge_run}] resumed", created_at=BASE_TS + 200),
                ),
            ),
        )
        for label, comments in cases:
            with self.subTest(case=label):
                snap = self._make_run7_snapshot(comments=comments)
                res = cp.evaluate_card_predicate(
                    snap, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES
                )
                self.assertFalse(res.eligible)
                self.assertEqual(res.reason, "malformed_run_marker")
                self.assertIsNone(res.episode)

    def test_fail_closed_huge_int_now_ts_and_claim_expires_at_no_overflow(self):
        res_clock = cp.evaluate_card_predicate(
            make_snapshot(), now_ts=10**400, approved_scopes=DEFAULT_SCOPES
        )
        self.assertFalse(res_clock.eligible)
        self.assertEqual(res_clock.reason, "invalid_clock")
        self.assertIsNone(res_clock.episode)

        snap_exp = make_snapshot(task=make_task(claim_expires_at=10**400))
        res_exp = cp.evaluate_card_predicate(
            snap_exp, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES
        )
        self.assertFalse(res_exp.eligible)
        self.assertEqual(res_exp.reason, "malformed_snapshot")
        self.assertIsNone(res_exp.episode)

    def test_release_rejects_control_chars_and_conflicting_nested_wait_preserves_normal_notes(self):
        hold = make_comment(10, "[manual-wait run=7 hold] paused", created_at=BASE_TS + 100)

        # Releases carrying NUL or non-printable control chars must never clear an active wait.
        for label, body in (
            ("nul", "[manual-release run=7] resumed\x00bad"),
            ("bel", "[manual-release run=7] resumed\x07"),
            ("esc", "[manual-release run=7] \x1b[31mresumed"),
        ):
            with self.subTest(control_release=label):
                snap = self._make_run7_snapshot(
                    comments=(hold, make_comment(11, body, created_at=BASE_TS + 200))
                )
                res = cp.evaluate_card_predicate(
                    snap, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES
                )
                self.assertFalse(res.eligible)
                self.assertEqual(res.reason, "waiting_hold")
                self.assertEqual(res.wait_kind, "hold")
                self.assertIsNone(res.episode)

        # Releases with conflicting nested [manual-wait must never clear an active wait.
        for label, body in (
            ("inline_wait", "[manual-release run=7] [manual-wait run=7 hold] still paused"),
            ("multiline_wait", "[manual-release run=7]\n[manual-wait run=7 approval] awaiting signoff"),
        ):
            with self.subTest(nested_wait_after_hold=label):
                snap = self._make_run7_snapshot(
                    comments=(hold, make_comment(11, body, created_at=BASE_TS + 200))
                )
                res = cp.evaluate_card_predicate(
                    snap, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES
                )
                self.assertFalse(res.eligible)
                self.assertEqual(res.reason, "waiting_hold")
                self.assertEqual(res.wait_kind, "hold")
                self.assertIsNone(res.episode)

        # Conflicting nested [manual-wait inside a release without prior hold also fails closed.
        snap_conflict_no_hold = self._make_run7_snapshot(
            comments=(
                make_comment(11, "[manual-release run=7] [manual-wait run=7 hold]", created_at=BASE_TS + 200),
            )
        )
        res_conflict = cp.evaluate_card_predicate(
            snap_conflict_no_hold, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES
        )
        self.assertFalse(res_conflict.eligible)
        self.assertEqual(res_conflict.reason, "waiting_ambiguous_hold")
        self.assertEqual(res_conflict.wait_kind, "ambiguous_hold")
        self.assertIsNone(res_conflict.episode)

        # Normal single-line and multiline release notes (even mentioning prose 'wait'/'hold') still release.
        for label, body in (
            ("prose_note", "[manual-release run=7] hold lifted after review, wait cleared"),
            ("multiline_note", "[manual-release run=7] resumed\ncontinuing next step"),
        ):
            with self.subTest(normal_release=label):
                snap = self._make_run7_snapshot(
                    comments=(hold, make_comment(11, body, created_at=BASE_TS + 200))
                )
                res = cp.evaluate_card_predicate(
                    snap, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES
                )
                self.assertTrue(res.eligible)
                self.assertEqual(res.anchor_ts, BASE_TS)
                self.assertEqual(res.episode.last_novel_progress_comment_id, 0)


    def test_mixed_control_markers_anywhere_rejected_without_granting_control_authority(self):
        baseline = cp.evaluate_card_predicate(
            self._make_run7_snapshot(),
            now_ts=BASE_TS + 900,
            approved_scopes=DEFAULT_SCOPES,
        )
        self.assertTrue(baseline.eligible)

        mixed_payloads = (
            "テスト12件通過 [manual-wait run=7 hold]",
            "generated report.json [manual-wait run=7 approval]",
            "ビルド成功 [manual-wait run=7 unknown]",
            "テスト12件通過 [manual-release run=7]",
            "テスト12件通過 [manual-progress run=7] テスト13件通過",
            "テスト12件通過 [manual-heartbeat run=7]",
            "テスト12件通過 [manual-reminder run=7]",
            "テスト12件通過\n[manual-wait run=7 hold]",
            "テスト12件通過 ［ｍａｎｕａｌ－ｗａｉｔ run=7 hold］",
        )
        for payload in mixed_payloads:
            with self.subTest(mixed_payload=payload):
                snap = self._make_run7_snapshot(
                    comments=(
                        make_comment(10, f"[manual-progress run=7] {payload}", created_at=BASE_TS + 800),
                    )
                )
                res = cp.evaluate_card_predicate(
                    snap, now_ts=BASE_TS + 900, approved_scopes=DEFAULT_SCOPES
                )
                self.assertTrue(res.eligible)
                self.assertEqual(res.reason, "eligible_stale")
                self.assertIsNone(res.wait_kind)
                self.assertEqual(res.anchor_ts, BASE_TS)
                self.assertEqual(res.episode.last_novel_progress_comment_id, 0)
                self.assertEqual(res.episode.key, baseline.episode.key)

        # A progress comment mixing in [manual-release] must neither clear a hold nor record progress.
        hold = make_comment(10, "[manual-wait run=7 hold] paused", created_at=BASE_TS + 100)
        mixed_release_prog = make_comment(
            11,
            "[manual-progress run=7] テスト12件通過 [manual-release run=7]",
            created_at=BASE_TS + 200,
        )
        snap_still_held = self._make_run7_snapshot(comments=(hold, mixed_release_prog))
        res_held = cp.evaluate_card_predicate(
            snap_still_held, now_ts=BASE_TS + 1200, approved_scopes=DEFAULT_SCOPES
        )
        self.assertFalse(res_held.eligible)
        self.assertEqual(res_held.reason, "waiting_hold")
        self.assertEqual(res_held.wait_kind, "hold")
        self.assertEqual(res_held.anchor_ts, BASE_TS)

        snap_after_real_release = self._make_run7_snapshot(
            comments=(
                hold,
                mixed_release_prog,
                make_comment(12, "[manual-release run=7] resumed", created_at=BASE_TS + 1250),
            )
        )
        res_released = cp.evaluate_card_predicate(
            snap_after_real_release, now_ts=BASE_TS + 1300, approved_scopes=DEFAULT_SCOPES
        )
        self.assertTrue(res_released.eligible)
        self.assertEqual(res_released.reason, "eligible_stale")
        self.assertEqual(res_released.anchor_ts, BASE_TS)
        self.assertEqual(res_released.episode.last_novel_progress_comment_id, 0)


if __name__ == "__main__":
    unittest.main()
