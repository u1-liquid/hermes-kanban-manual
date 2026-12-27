"""Offline unified scan integration tests (stdlib Python, synthetic fixtures only).

Boundary honesty:
- Host entrypoint (`__init__.py`) and manifest (`plugin.yaml`) checks are static
  only because `__init__.py` imports host `hermes_cli.*` modules at top level.
- Runtime scan tests exercise the real product modules (`watchdog`, `card_predicate`,
  `episode_ledger`, `handoff`) through `watchdog.register_h1_tools` with synthetic
  stdlib-only bindings at unavailable host/delivery boundaries, fresh disposable
  SQLite databases under the supplied `TMPDIR`/`HOME`, and a fixed synthetic clock.
- No live host wiring, live transport, or live receipt is claimed.
"""

from __future__ import annotations

import ast
import importlib
import importlib.machinery
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
import types
import unittest

import card_predicate as cp
import episode_ledger as el
import handoff
import watchdog


REPO_ROOT = Path(__file__).resolve().parents[1]
MANIFEST_PATH = REPO_ROOT / "plugin.yaml"
ENTRYPOINT_PATH = REPO_ROOT / "__init__.py"

BASE_TS = 1_700_200_000
SCAN_CADENCE = 600
STALE_THRESHOLD = 900

BOARD_MAIN = "personal"
TENANT_MAIN = "tenant-syn-scan"
BOARD_ALT = "team-ops"
BOARD_ROGUE = "unapproved-board"

TASK_MAIN = "t_4a1b2c01"
TASK_ALT = "t_4a1b2c02"
TASK_THIRD = "t_4a1b2c03"
TASK_FOURTH = "t_4a1b2c04"
TASK_ROGUE = "t_4a1b2c05"

OWNER_RORY = "rory"
OWNER_SANDRA = "sandra"
RECIPIENT_REBECCA = "rebecca"
PERSONA_BOT = "persona-helper"

REQUIRED_SCAN_SYMBOLS = (
    "OfflineScanRuntime",
    "VerifiedAssigneeRoute",
    "DeliveryRequest",
    "DeliveryOutcome",
    "build_safe_watchdog_prompt",
)


def _temp_base_dir() -> str:
    base = os.environ.get("TMPDIR") or os.environ.get("HOME")
    if not base or not os.path.isdir(base):
        raise RuntimeError(f"Expected valid TMPDIR/HOME directory, got {base!r}")
    return base


def _parse_manifest_provides_tools(manifest_path: Path) -> list[str]:
    text = manifest_path.read_text(encoding="utf-8")
    match = re.search(r"(?m)^provides_tools:\s*\[([^\]]*)\]\s*$", text)
    if match is None:
        raise AssertionError("provides_tools inline list not found in plugin.yaml")
    raw_items = match.group(1).strip()
    if not raw_items:
        return []
    return [item.strip().strip("'\"") for item in raw_items.split(",") if item.strip()]


class _SyntheticPluginContext:
    """Compact stdlib synthetic plugin registration context."""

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
        entry = self.tools[tool_name]
        handler = entry["handler"]
        assert callable(handler)
        raw = handler(args)
        assert isinstance(raw, str), f"{tool_name} must return a JSON string"
        parsed = json.loads(raw)
        assert isinstance(parsed, dict)
        return parsed


def _make_task(
    *,
    task_id: str = TASK_MAIN,
    status: str = "running",
    assignee: str | None = OWNER_RORY,
    tenant: str | None = TENANT_MAIN,
    current_run_id: int | None = 242,
    claim_lock: str | None = None,
    worker_pid: int | None = None,
    scheduled_until: int | None = None,
    goal_mode: object = False,
    workflow_template_id: str | None = None,
    claim_expires_at: int | None = None,
    source: str | None = None,
) -> cp.TaskRow:
    eff_lock = claim_lock if claim_lock is not None else (f"manual:{assignee}" if assignee else None)
    return cp.TaskRow(
        id=task_id,
        status=status,
        assignee=assignee,
        tenant=tenant,
        current_run_id=current_run_id,
        claim_lock=eff_lock,
        worker_pid=worker_pid,
        scheduled_until=scheduled_until,
        goal_mode=goal_mode,
        workflow_template_id=workflow_template_id,
        claim_expires_at=claim_expires_at,
        source=source,
    )


def _make_run(
    *,
    run_id: int = 242,
    task_id: str = TASK_MAIN,
    status: str = "running",
    profile: str | None = OWNER_RORY,
    claim_lock: str | None = None,
    started_at: int = BASE_TS,
    ended_at: int | None = None,
    outcome: str | None = None,
    worker_pid: int | None = None,
    started_at_ns: int | None = None,
    source: str | None = None,
) -> cp.RunRow:
    eff_lock = claim_lock if claim_lock is not None else (f"manual:{profile}" if profile else None)
    return cp.RunRow(
        id=run_id,
        task_id=task_id,
        status=status,
        profile=profile,
        claim_lock=eff_lock,
        started_at=started_at,
        ended_at=ended_at,
        outcome=outcome,
        worker_pid=worker_pid,
        started_at_ns=started_at_ns,
        source=source,
    )


def _make_comment(
    comment_id: int,
    body: str,
    *,
    created_at: int,
    author: str = OWNER_RORY,
    task_id: str = TASK_MAIN,
    created_at_ns: int | None = None,
) -> cp.CommentRow:
    return cp.CommentRow(
        id=comment_id,
        task_id=task_id,
        author=author,
        body=body,
        created_at=created_at,
        created_at_ns=created_at_ns,
    )


def _make_snapshot(
    *,
    board_identity: str = BOARD_MAIN,
    tenant: str | None = TENANT_MAIN,
    task: cp.TaskRow | None = None,
    runs: tuple[cp.RunRow, ...] | None = None,
    comments: tuple[cp.CommentRow, ...] = (),
    unsatisfied_parents: tuple[str, ...] = (),
    board_archived: bool = False,
) -> cp.CardSnapshot:
    task_row = _make_task(tenant=tenant) if task is None else task
    run_rows = (_make_run(task_id=task_row.id),) if runs is None else tuple(runs)
    return cp.CardSnapshot(
        board_identity=board_identity,
        tenant=tenant,
        task=task_row,
        runs=run_rows,
        comments=tuple(comments),
        unsatisfied_parents=tuple(unsatisfied_parents),
        board_archived=board_archived,
    )


class ScanIntegrationOfflineTests(unittest.TestCase):
    """Offline unified scan integration and legacy watcher retirement tests."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(dir=_temp_base_dir(), prefix="scanoff_")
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
        filename: str = "episode_ledger.sqlite3",
        *,
        initialize: bool = True,
        scan_interval_seconds: float = SCAN_CADENCE,
        pre_send_lease_seconds: float = 60,
        scanner_lease_seconds: float = 300,
    ) -> tuple[sqlite3.Connection, el.EpisodeLedger]:
        conn = sqlite3.connect(self._path(filename), timeout=5.0, isolation_level="")
        conn.execute("PRAGMA journal_mode=DELETE")
        self._connections.append(conn)
        ledger = el.EpisodeLedger(
            conn,
            scan_interval_seconds=scan_interval_seconds,
            pre_send_lease_seconds=pre_send_lease_seconds,
            scanner_lease_seconds=scanner_lease_seconds,
            initialize=initialize,
        )
        return conn, ledger

    def _open_handoff_store(self, filename: str = "handoff_activity.sqlite3") -> handoff.SQLiteHandoffStore:
        store = handoff.SQLiteHandoffStore(self._path(filename))
        self._stores.append(store)
        return store

    def _make_principal(
        self,
        principal_id: str,
        *,
        board_id: str = BOARD_MAIN,
        tenant_id: str = TENANT_MAIN,
        task_id: str = TASK_MAIN,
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

    def _owner_grants(self) -> frozenset[str]:
        return frozenset(
            {
                handoff.GRANT_HANDOFF_SEND,
                handoff.GRANT_REMINDER_SCAN,
                handoff.GRANT_PROGRESS_WRITE,
                handoff.GRANT_HEARTBEAT_WRITE,
            }
        )

    def _assert_existing_controls_then_scan_capability(self) -> None:
        """Verify retained registration controls first, then assert unified scan capability."""
        probe_ctx = _SyntheticPluginContext()
        probe_coord = watchdog.register_h1_tools(probe_ctx)

        for retained in (
            "kanban_handoff",
            "kanban_ack",
            "kanban_progress",
            "kanban_manual_heartbeat",
        ):
            self.assertIn(
                retained,
                probe_ctx.tools,
                f"Retained tool {retained!r} missing from register_h1_tools(ctx)",
            )
        self.assertNotIn(
            "kanban_heartbeat",
            probe_ctx.tools,
            "register_h1_tools(ctx) must never override native kanban_heartbeat",
        )
        unbound_scan = probe_coord.scan_once()
        self.assertIs(unbound_scan["ok"], False)
        self.assertEqual(unbound_scan["code"], "unqualified_binding")

        for symbol in REQUIRED_SCAN_SYMBOLS:
            self.assertTrue(
                hasattr(watchdog, symbol),
                f"missing integrated scan capability symbol on watchdog: {symbol}",
            )
        self.assertTrue(
            hasattr(watchdog.H1Coordinator, "shutdown"),
            "missing integrated scan capability method: H1Coordinator.shutdown",
        )

    def _make_verified_route_resolver(
        self,
        routes: dict[str, tuple[str, str]],
    ):
        def _resolve(
            assignee_id: str,
            board_identity: str,
            tenant: str | None,
            task_id: str,
            run_id: int,
        ):
            del board_identity, tenant, task_id, run_id
            spec = routes.get(assignee_id)
            if spec is None:
                return None
            route_id, channel = spec
            return watchdog.VerifiedAssigneeRoute(
                assignee_id=assignee_id,
                route_id=route_id,
                channel=channel,
                authority_verified=True,
            )

        return _resolve

    def _make_recording_sink(self, deliveries: list[dict[str, object]], *, outcome_fn=None):
        def _sink(req):
            record = {
                "kind": req.kind,
                "board_identity": req.board_identity,
                "tenant": req.tenant,
                "task_id": req.task_id,
                "run_id": req.run_id,
                "recipient_id": req.recipient_id,
                "route_id": req.route.route_id,
                "channel": req.route.channel,
                "authority_verified": req.route.authority_verified,
                "prompt": req.prompt,
                "episode_key": req.episode_key,
                "send_nonce": req.send_nonce,
                "handoff_id": req.handoff_id,
                "attempt_id": req.attempt_id,
                "attempt_number": req.attempt_number,
                "attempt_kind": req.attempt_kind,
            }
            deliveries.append(record)
            if outcome_fn is not None:
                return outcome_fn(req, len(deliveries))
            return watchdog.DeliveryOutcome(
                status="accepted",
                receipt_id=f"syn-rcpt-{len(deliveries)}",
                send_nonce=req.send_nonce,
                proven_non_send=False,
                reason="synthetic_accepted",
                live_receipt=False,
            )

        return _sink

    def test_01_registration_controls_and_static_legacy_watcher_retirement(self) -> None:
        """Check retained manifest/entrypoint controls first, then assert unified scan & legacy watcher retirement."""
        tools = _parse_manifest_provides_tools(MANIFEST_PATH)
        for retained in (
            "kanban_start",
            "kanban_pause",
            "kanban_resume",
            "kanban_finish",
            "kanban_handoff",
            "kanban_ack",
            "kanban_progress",
            "kanban_manual_heartbeat",
        ):
            self.assertIn(retained, tools)
        self.assertNotIn("kanban_heartbeat", tools)

        # Retained registration controls first, then missing integrated scan capability assertion.
        self._assert_existing_controls_then_scan_capability()

        # Verify register_h1_tools hooks ctx.on_unload cleanly.
        ctx = _SyntheticPluginContext()
        coord = watchdog.register_h1_tools(ctx)
        self.assertTrue(
            any(cb == coord.shutdown for cb in ctx.unload_callbacks),
            "register_h1_tools(ctx) must register coordinator.shutdown on ctx.on_unload",
        )

        # Static AST verification of __init__.py: manual controls preserved, legacy watcher retired.
        source = ENTRYPOINT_PATH.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(ENTRYPOINT_PATH))

        class_names = {
            node.name for node in tree.body if isinstance(node, ast.ClassDef)
        }
        self.assertNotIn(
            "_ManualWatchdog",
            class_names,
            "Legacy original-session _ManualWatchdog must be retired from __init__.py",
        )
        self.assertNotIn(
            "_WatchBinding",
            class_names,
            "Legacy start-session _WatchBinding must be retired from __init__.py",
        )

        fn_names = {
            node.name for node in tree.body if isinstance(node, ast.FunctionDef)
        }
        for required_fn in ("change", "handle", "register"):
            self.assertIn(required_fn, fn_names)

        # Verify register(ctx) preserves manual tools, delegates to register_h1_tools, no legacy loop.
        register_fn = next(
            node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "register"
        )
        reg_literals = {
            node.value
            for node in ast.walk(register_fn)
            if isinstance(node, ast.Constant) and isinstance(node.value, str)
        }
        for action in ("start", "pause", "resume", "finish"):
            self.assertIn(action, reg_literals)
        self.assertNotIn("kanban_heartbeat", reg_literals)
        self.assertNotIn("manual_watchdog", reg_literals)

        # Verify handle() retains key pre-claim safeguards and does not call bind_after_claim.
        handle_fn = next(
            node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "handle"
        )
        handle_literals = {
            node.value
            for node in ast.walk(handle_fn)
            if isinstance(node, ast.Constant) and isinstance(node.value, str)
        }
        for guard_lit in (
            "HERMES_KANBAN_TASK",
            "HERMES_KANBAN_DB",
            "dispatch_in_gateway",
            "reconcile_orphans",
            ".dispatcher.lock",
        ):
            self.assertIn(guard_lit, handle_literals)
        handle_attrs = {
            node.attr for node in ast.walk(handle_fn) if isinstance(node, ast.Attribute)
        }
        self.assertNotIn("bind_after_claim", handle_attrs)
        self.assertNotIn("reserve_claim", handle_attrs)
        self.assertNotIn("unwatch", handle_attrs)

    def test_02_sourceless_preexisting_card_600_silent_1200_single_prompt_despite_checked_heartbeat_and_reopen_silence(
        self,
    ) -> None:
        """Source-less preexisting card: 600s silent, 1200s 1 prompt to verified assignee despite heartbeat, reopen silent."""
        self._assert_existing_controls_then_scan_capability()

        clock = handoff.SyntheticClock(BASE_TS)
        h1_store = self._open_handoff_store("t02_h1.sqlite3")
        h1_store.seed_task(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_MAIN,
            task_id=TASK_MAIN,
            current_manual_run_id=242,
            owner_id=OWNER_RORY,
            status="running",
            claim_token="manual:rory",
            eligible_recipients=(RECIPIENT_REBECCA,),
            personas=(PERSONA_BOT,),
        )
        h1_svc = handoff.OfflineHandoffService(h1_store, clock)
        owner_ctx = self._make_principal(OWNER_RORY, grants=self._owner_grants())
        insp_box: list[object] = [None]
        h1_rt = watchdog.OfflineH1Runtime(
            service=h1_svc,
            principal_resolver=lambda: owner_ctx,
            inspection_resolver=lambda: insp_box[0],
        )

        # Preexisting source-less running manual card with NO original session binding.
        snap = _make_snapshot(
            task=_make_task(source=None, claim_expires_at=BASE_TS + 300),
            runs=(_make_run(source=None),),
        )
        deliveries: list[dict[str, object]] = []
        _, ledger1 = self._open_ledger("t02_ledger.sqlite3")
        scan_rt1 = watchdog.OfflineScanRuntime(
            ledger=ledger1,
            shard_id=BOARD_MAIN,
            scanner_id="scanner-1",
            approved_scopes=(cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),),
            clock=clock.now,
            snapshot_provider=lambda: (snap,),
            snapshot_revalidator=lambda b, t, tid: snap if (b, t, tid) == (BOARD_MAIN, TENANT_MAIN, TASK_MAIN) else None,
            route_resolver=self._make_verified_route_resolver(
                {OWNER_RORY: ("route-rory-1", "synthetic-dm"), OWNER_SANDRA: ("route-sandra-1", "synthetic-dm")}
            ),
            delivery_sink=self._make_recording_sink(deliveries),
            dispatcher_guard=lambda: (True, "ok"),
            cadence_anchor_ts=BASE_TS,
        )
        ctx1 = _SyntheticPluginContext()
        coord1 = watchdog.register_h1_tools(ctx1, offline_runtime=h1_rt, scan_runtime=scan_rt1)

        # Native heartbeat helper remains preserved and unregistered.
        native_hb = handoff.preserve_native_heartbeat(
            handoff.NativeHeartbeat(source="native-host", timestamp=clock.now(), token="nat-1")
        )
        self.assertTrue(native_hb.preserved)
        self.assertFalse(native_hb.requires_registration)

        # Perform independent prior inspection + checked manual heartbeat at +500s.
        clock.advance(500)
        insp_box[0] = h1_svc.inspect_task_for_heartbeat(owner_ctx, summary="checked active card")
        hb_res = ctx1.call(
            "kanban_manual_heartbeat",
            {"board": BOARD_MAIN, "task_id": TASK_MAIN, "run_id": 242, "note": "still working"},
        )
        self.assertIs(hb_res["ok"], True, hb_res)
        self.assertEqual(hb_res["heartbeat"]["heartbeat_count"], 1)
        self.assertIs(hb_res["heartbeat"]["advances_progress"], False)

        # Scan at +600s: silent.
        clock.advance(100)
        res_600 = coord1.scan_once()
        self.assertIs(res_600["ok"], True, res_600)
        self.assertIs(res_600["scanned"], True)
        self.assertIs(res_600["live_receipt_claimed"], False)
        self.assertEqual(len(deliveries), 0)
        self.assertEqual(res_600["cards"][0]["predicate_reason"], "healthy_within_threshold")

        # Another checked manual heartbeat at +1000s still must NOT prevent 1200s prompt!
        clock.advance(400)
        hb_res2 = ctx1.call(
            "kanban_manual_heartbeat",
            {"board": BOARD_MAIN, "task_id": TASK_MAIN, "run_id": 242, "note": "alive check 2"},
        )
        self.assertIs(hb_res2["ok"], True, hb_res2)
        self.assertEqual(hb_res2["heartbeat"]["heartbeat_count"], 2)

        # Scan at +1200s: exactly ONE prompt ONLY to verified current assignee.
        clock.advance(200)
        res_1200 = coord1.scan_once()
        self.assertIs(res_1200["ok"], True, res_1200)
        self.assertIs(res_1200["scanned"], True)
        self.assertEqual(len(deliveries), 1)
        sent = deliveries[0]
        self.assertEqual(sent["kind"], "stale_card")
        self.assertEqual(sent["recipient_id"], OWNER_RORY)
        self.assertEqual(sent["route_id"], "route-rory-1")
        self.assertTrue(sent["send_nonce"])
        self.assertTrue(sent["episode_key"])

        card_rec = res_1200["cards"][0]
        self.assertEqual(card_rec["committed_ledger_state"], "accepted")
        self.assertEqual(card_rec["send_nonce"], sent["send_nonce"])
        self.assertEqual(card_rec["receipt_id"], "syn-rcpt-1")
        self.assertIs(card_rec["live_receipt"], False)
        ep_row = ledger1.inspect_episode(card_rec["episode_key"])
        self.assertIsNotNone(ep_row)
        assert ep_row is not None
        self.assertEqual(ep_row.state, "accepted")
        self.assertEqual(ep_row.receipt_id, "syn-rcpt-1")

        # Safe prompt contract check.
        prompt = str(sent["prompt"]).lower()
        for token in (BOARD_MAIN, TASK_MAIN, "242", OWNER_RORY):
            self.assertIn(token.lower(), prompt)
        for phrase in (
            "inspect",
            "stopped",
            "authorized",
            "transition",
            "ttl",
            "dispatch",
            "relaunch",
            "duplicate writers",
            "expand permissions",
        ):
            self.assertIn(phrase, prompt)

        # Shutdown, close, and reopen fresh SQLite + fresh coordinator: same episode stays silent.
        shut = coord1.shutdown(now_ts=clock.now())
        self.assertIs(shut["ok"], True)
        h1_store.close()

        h1_store2 = self._open_handoff_store("t02_h1.sqlite3")
        h1_svc2 = handoff.OfflineHandoffService(h1_store2, clock)
        h1_rt2 = watchdog.OfflineH1Runtime(
            service=h1_svc2,
            principal_resolver=lambda: owner_ctx,
            inspection_resolver=lambda: None,
        )
        _, ledger2 = self._open_ledger("t02_ledger.sqlite3", initialize=False)
        # Pruning must never rearm accepted dedup identity by age.
        clock.advance(86_400)
        pruned = ledger2.prune_resolved(older_than_ts=clock.now() - 10, now_ts=clock.now())
        self.assertEqual(pruned.pruned_count, 0)

        scan_rt2 = watchdog.OfflineScanRuntime(
            ledger=ledger2,
            shard_id=BOARD_MAIN,
            scanner_id="scanner-restarted",
            approved_scopes=(cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),),
            clock=clock.now,
            snapshot_provider=lambda: (snap,),
            snapshot_revalidator=lambda b, t, tid: snap if (b, t, tid) == (BOARD_MAIN, TENANT_MAIN, TASK_MAIN) else None,
            route_resolver=self._make_verified_route_resolver({OWNER_RORY: ("route-rory-1", "synthetic-dm")}),
            delivery_sink=self._make_recording_sink(deliveries),
            dispatcher_guard=lambda: (True, "ok"),
        )
        ctx2 = _SyntheticPluginContext()
        coord2 = watchdog.register_h1_tools(ctx2, offline_runtime=h1_rt2, scan_runtime=scan_rt2)
        res_reopen = coord2.scan_once()
        self.assertIs(res_reopen["ok"], True, res_reopen)
        self.assertEqual(len(deliveries), 1, "Restart/reopen must stay silent for same episode")
        self.assertEqual(res_reopen["cards"][0]["ledger_reserve_status"], "already_accepted")

    def test_03_exact_900s_boundary_and_novel_registered_progress_vs_replay(self) -> None:
        """Exact 899s silent / 900s fire; novel registered kanban_progress postpones & rearms while replay does not."""
        self._assert_existing_controls_then_scan_capability()

        # Part A: Exact 899s vs 900s threshold boundary.
        clock_a = handoff.SyntheticClock(BASE_TS)
        snap_a = _make_snapshot()
        deliveries_a: list[dict[str, object]] = []
        _, ledger_a = self._open_ledger("t03a_ledger.sqlite3")
        scan_rt_a = watchdog.OfflineScanRuntime(
            ledger=ledger_a,
            shard_id=BOARD_MAIN,
            scanner_id="scanner-boundary",
            approved_scopes=(cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),),
            clock=clock_a.now,
            snapshot_provider=lambda: (snap_a,),
            snapshot_revalidator=lambda b, t, tid: snap_a,
            route_resolver=self._make_verified_route_resolver({OWNER_RORY: ("route-rory", "syn")}),
            delivery_sink=self._make_recording_sink(deliveries_a),
            dispatcher_guard=lambda: (True, "ok"),
        )
        coord_a = watchdog.H1Coordinator(scan_runtime=scan_rt_a)

        clock_a.advance(899)
        r899 = coord_a.scan_once(respect_cadence=False)
        self.assertIs(r899["ok"], True)
        self.assertEqual(len(deliveries_a), 0)
        self.assertEqual(r899["cards"][0]["predicate_reason"], "healthy_within_threshold")

        clock_a.advance(1)
        r900 = coord_a.scan_once(respect_cadence=False)
        self.assertIs(r900["ok"], True)
        self.assertEqual(len(deliveries_a), 1)
        self.assertEqual(r900["cards"][0]["committed_ledger_state"], "accepted")

        # Part B: Novel registered kanban_progress vs duplicate replay across reopen.
        clock_b = handoff.SyntheticClock(BASE_TS)
        store_b = self._open_handoff_store("t03b_h1.sqlite3")
        store_b.seed_task(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_MAIN,
            task_id=TASK_MAIN,
            current_manual_run_id=242,
            owner_id=OWNER_RORY,
            status="running",
            claim_token="manual:rory",
            eligible_recipients=(RECIPIENT_REBECCA,),
        )
        svc_b = handoff.OfflineHandoffService(store_b, clock_b)
        owner_ctx = self._make_principal(OWNER_RORY, grants=self._owner_grants())
        h1_rt_b = watchdog.OfflineH1Runtime(service=svc_b, principal_resolver=lambda: owner_ctx)
        snap_b = _make_snapshot()
        deliveries_b: list[dict[str, object]] = []
        _, ledger_b = self._open_ledger("t03b_ledger.sqlite3")
        scan_rt_b = watchdog.OfflineScanRuntime(
            ledger=ledger_b,
            shard_id=BOARD_MAIN,
            scanner_id="scanner-prog",
            approved_scopes=(cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),),
            clock=clock_b.now,
            snapshot_provider=lambda: (snap_b,),
            snapshot_revalidator=lambda b, t, tid: snap_b,
            route_resolver=self._make_verified_route_resolver({OWNER_RORY: ("route-rory", "syn")}),
            delivery_sink=self._make_recording_sink(deliveries_b),
            dispatcher_guard=lambda: (True, "ok"),
        )
        ctx_b = _SyntheticPluginContext()
        coord_b = watchdog.register_h1_tools(ctx_b, offline_runtime=h1_rt_b, scan_runtime=scan_rt_b)

        # Novel progress at +500s resets anchor to BASE_TS + 500.
        clock_b.advance(500)
        p1 = ctx_b.call(
            "kanban_progress",
            {"board": BOARD_MAIN, "task_id": TASK_MAIN, "run_id": 242, "evidence": "built scan integration v1"},
        )
        self.assertIs(p1["ok"], True, p1)
        self.assertIs(p1["progress"]["advanced"], True)
        self.assertEqual(p1["progress"]["progress_seq"], 1)

        # At +1200s (700s since novel progress): still healthy/silent!
        clock_b.advance(700)
        s1200 = coord_b.scan_once(respect_cadence=False)
        self.assertEqual(len(deliveries_b), 0)
        self.assertEqual(s1200["cards"][0]["predicate_reason"], "healthy_within_threshold")

        # Replayed identical evidence at +1350s: duplicate, must NOT postpone +1400s!
        clock_b.advance(150)
        p1_dup = ctx_b.call(
            "kanban_progress",
            {"board": BOARD_MAIN, "task_id": TASK_MAIN, "run_id": 242, "evidence": "built scan integration v1"},
        )
        self.assertIs(p1_dup["ok"], True)
        self.assertIs(p1_dup["progress"]["advanced"], False)
        self.assertIs(p1_dup["progress"]["duplicate"], True)

        # At +1399s (899s since novel progress): still silent.
        clock_b.advance(49)
        coord_b.scan_once(respect_cadence=False)
        self.assertEqual(len(deliveries_b), 0)

        # At +1400s (exact 900s since novel progress, only 50s since replay): fires once!
        clock_b.advance(1)
        s1400 = coord_b.scan_once(respect_cadence=False)
        self.assertEqual(len(deliveries_b), 1)
        ep_key_1 = s1400["cards"][0]["episode_key"]
        self.assertEqual(s1400["cards"][0]["committed_ledger_state"], "accepted")

        # Replay again after reopen: must NOT rearm!
        coord_b.shutdown(now_ts=clock_b.now())
        store_b.close()

        store_b2 = self._open_handoff_store("t03b_h1.sqlite3")
        svc_b2 = handoff.OfflineHandoffService(store_b2, clock_b)
        h1_rt_b2 = watchdog.OfflineH1Runtime(service=svc_b2, principal_resolver=lambda: owner_ctx)
        _, ledger_b2 = self._open_ledger("t03b_ledger.sqlite3", initialize=False)
        scan_rt_b2 = watchdog.OfflineScanRuntime(
            ledger=ledger_b2,
            shard_id=BOARD_MAIN,
            scanner_id="scanner-prog-2",
            approved_scopes=(cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),),
            clock=clock_b.now,
            snapshot_provider=lambda: (snap_b,),
            snapshot_revalidator=lambda b, t, tid: snap_b,
            route_resolver=self._make_verified_route_resolver({OWNER_RORY: ("route-rory", "syn")}),
            delivery_sink=self._make_recording_sink(deliveries_b),
            dispatcher_guard=lambda: (True, "ok"),
        )
        ctx_b2 = _SyntheticPluginContext()
        coord_b2 = watchdog.register_h1_tools(ctx_b2, offline_runtime=h1_rt_b2, scan_runtime=scan_rt_b2)

        clock_b.advance(100)
        p1_reopen_dup = ctx_b2.call(
            "kanban_progress",
            {"board": BOARD_MAIN, "task_id": TASK_MAIN, "run_id": 242, "evidence": "built scan integration v1"},
        )
        self.assertIs(p1_reopen_dup["progress"]["duplicate"], True)

        clock_b.advance(1000)
        s_after_dup = coord_b2.scan_once(respect_cadence=False)
        self.assertEqual(len(deliveries_b), 1, "Replayed progress must not rearm episode")
        self.assertEqual(s_after_dup["cards"][0]["episode_key"], ep_key_1)
        self.assertEqual(s_after_dup["cards"][0]["ledger_reserve_status"], "already_accepted")

        # Genuinely novel registered progress rearms a distinct episode after 900s!
        p2 = ctx_b2.call(
            "kanban_progress",
            {"board": BOARD_MAIN, "task_id": TASK_MAIN, "run_id": 242, "evidence": {"phase": "v2", "checks": 9}},
        )
        self.assertIs(p2["progress"]["advanced"], True)
        self.assertEqual(p2["progress"]["progress_seq"], 2)

        clock_b.advance(600)
        coord_b2.scan_once(respect_cadence=False)
        self.assertEqual(len(deliveries_b), 1)

        clock_b.advance(300)
        s_rearmed = coord_b2.scan_once(respect_cadence=False)
        self.assertEqual(len(deliveries_b), 2)
        ep_key_2 = s_rearmed["cards"][0]["episode_key"]
        self.assertNotEqual(ep_key_2, ep_key_1)
        self.assertEqual(s_rearmed["cards"][0]["committed_ledger_state"], "accepted")

    def test_04_pending_h1_due_retry_independent_of_heartbeat_and_progress_then_ack_reopen_silence(
        self,
    ) -> None:
        """Pending H1 reminders fire on schedule despite heartbeat & progress, cap at 3, and ACK+reopen silences."""
        self._assert_existing_controls_then_scan_capability()

        clock = handoff.SyntheticClock(BASE_TS)
        store1 = self._open_handoff_store("t04_h1.sqlite3")
        store1.seed_task(
            board_id=BOARD_MAIN,
            tenant_id=TENANT_MAIN,
            task_id=TASK_MAIN,
            current_manual_run_id=242,
            owner_id=OWNER_RORY,
            status="running",
            claim_token="manual:rory",
            eligible_recipients=(RECIPIENT_REBECCA,),
            personas=(PERSONA_BOT,),
        )
        svc1 = handoff.OfflineHandoffService(store1, clock)
        owner_ctx = self._make_principal(OWNER_RORY, grants=self._owner_grants())
        recip_ctx = self._make_principal(
            RECIPIENT_REBECCA, grants=frozenset({handoff.GRANT_HANDOFF_ACK})
        )
        active_principal = [owner_ctx]
        active_insp: list[object] = [None]
        h1_rt1 = watchdog.OfflineH1Runtime(
            service=svc1,
            principal_resolver=lambda: active_principal[0],
            inspection_resolver=lambda: active_insp[0],
        )

        # Card snapshot intentionally paused/waiting so only H1 reminders are measured here.
        waiting_snap = _make_snapshot(
            comments=(_make_comment(1, "[manual-wait run=242 approval] awaiting handoff ack", created_at=BASE_TS + 1),),
        )
        deliveries: list[dict[str, object]] = []
        _, ledger1 = self._open_ledger("t04_ledger.sqlite3")
        scan_rt1 = watchdog.OfflineScanRuntime(
            ledger=ledger1,
            shard_id=BOARD_MAIN,
            scanner_id="scanner-h1",
            approved_scopes=(cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),),
            clock=clock.now,
            snapshot_provider=lambda: (waiting_snap,),
            snapshot_revalidator=lambda b, t, tid: waiting_snap,
            route_resolver=self._make_verified_route_resolver(
                {
                    OWNER_RORY: ("route-rory", "syn"),
                    RECIPIENT_REBECCA: ("route-rebecca", "syn-h1"),
                }
            ),
            delivery_sink=self._make_recording_sink(deliveries),
            dispatcher_guard=lambda: (True, "ok"),
            cadence_anchor_ts=BASE_TS,
        )
        ctx1 = _SyntheticPluginContext()
        coord1 = watchdog.register_h1_tools(ctx1, offline_runtime=h1_rt1, scan_runtime=scan_rt1)

        # Create handoff #1 (for retry cap test) and handoff #2 (for ACK + reopen silence test).
        h1_res = ctx1.call(
            "kanban_handoff",
            {
                "board": BOARD_MAIN,
                "task_id": TASK_MAIN,
                "run_id": 242,
                "request_id": "req-cap-1",
                "recipient": RECIPIENT_REBECCA,
                "report": "intermediate",
                "summary": "Review slice A",
                "completed": "Slice A built",
                "remaining": "Slice B",
                "next_action": "ACK slice A",
            },
        )
        self.assertIs(h1_res["ok"], True, h1_res)
        hid1 = h1_res["persistence"]["handoff_id"]

        h2_res = ctx1.call(
            "kanban_handoff",
            {
                "board": BOARD_MAIN,
                "task_id": TASK_MAIN,
                "run_id": 242,
                "request_id": "req-ack-2",
                "recipient": RECIPIENT_REBECCA,
                "report": "decision",
                "summary": "Need ACK on decision",
                "completed": "Drafted options",
                "remaining": "Await decision",
                "next_action": "ACK decision",
            },
        )
        self.assertIs(h2_res["ok"], True, h2_res)
        hid2 = h2_res["persistence"]["handoff_id"]

        # Record checked heartbeat AND novel registered progress at +400s: must NOT suppress H1!
        clock.advance(400)
        active_insp[0] = svc1.inspect_task_for_heartbeat(owner_ctx, summary="inspected before progress")
        self.assertIs(
            ctx1.call(
                "kanban_manual_heartbeat",
                {"board": BOARD_MAIN, "task_id": TASK_MAIN, "run_id": 242, "note": "owner alive"},
            )["ok"],
            True,
        )
        self.assertIs(
            ctx1.call(
                "kanban_progress",
                {"board": BOARD_MAIN, "task_id": TASK_MAIN, "run_id": 242, "evidence": "independent owner work"},
            )["progress"]["advanced"],
            True,
        )

        # +600s scan: H1 cooldown blocks reminders.
        clock.advance(200)
        scan_600 = coord1.scan_once()
        self.assertIs(scan_600["ok"], True)
        self.assertEqual(len(deliveries), 0)

        # +1200s scan: both pending H1 handoffs get reminder #1 (attempt #2) to verified recipient.
        clock.advance(600)
        scan_1200 = coord1.scan_once()
        self.assertIs(scan_1200["ok"], True)
        self.assertEqual(len(deliveries), 2)
        for d in deliveries:
            self.assertEqual(d["kind"], "h1_reminder")
            self.assertEqual(d["recipient_id"], RECIPIENT_REBECCA)
            self.assertEqual(d["route_id"], "route-rebecca")
            self.assertEqual(d["attempt_number"], 2)
        # Delivery never implies ACK.
        self.assertFalse(svc1.get_handoff(owner_ctx, hid1).acked)
        self.assertFalse(svc1.get_handoff(owner_ctx, hid2).acked)
        self.assertEqual(store1.list_attempts(hid1)[-1].status, "delivered_unacked")

        # Recipient ACKs handoff #2, then close & reopen both SQLite stores!
        active_principal[0] = recip_ctx
        ack2 = ctx1.call(
            "kanban_ack",
            {"board": BOARD_MAIN, "task_id": TASK_MAIN, "run_id": 242, "handoff_id": hid2},
        )
        self.assertIs(ack2["ok"], True, ack2)
        self.assertIs(ack2["ack"]["acked"], True)
        active_principal[0] = owner_ctx

        coord1.shutdown(now_ts=clock.now())
        store1.close()

        store2 = self._open_handoff_store("t04_h1.sqlite3")
        svc2 = handoff.OfflineHandoffService(store2, clock)
        h1_rt2 = watchdog.OfflineH1Runtime(service=svc2, principal_resolver=lambda: owner_ctx)
        _, ledger2 = self._open_ledger("t04_ledger.sqlite3", initialize=False)
        scan_rt2 = watchdog.OfflineScanRuntime(
            ledger=ledger2,
            shard_id=BOARD_MAIN,
            scanner_id="scanner-h1-reopened",
            approved_scopes=(cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),),
            clock=clock.now,
            snapshot_provider=lambda: (waiting_snap,),
            snapshot_revalidator=lambda b, t, tid: waiting_snap,
            route_resolver=self._make_verified_route_resolver(
                {OWNER_RORY: ("route-rory", "syn"), RECIPIENT_REBECCA: ("route-rebecca", "syn-h1")}
            ),
            delivery_sink=self._make_recording_sink(deliveries),
            dispatcher_guard=lambda: (True, "ok"),
            cadence_anchor_ts=clock.now(),
        )
        coord2 = watchdog.H1Coordinator(offline_runtime=h1_rt2, scan_runtime=scan_rt2)

        # +1800s (600s since attempt #2): cooldown blocks hid1; hid2 stays silent (acked).
        clock.advance(600)
        coord2.scan_once()
        self.assertEqual(len(deliveries), 2)

        # +2400s (1200s since attempt #2): ONLY hid1 gets final reminder #2 (attempt #3); hid2 stays silent!
        clock.advance(600)
        scan_2400 = coord2.scan_once()
        self.assertIs(scan_2400["ok"], True)
        self.assertEqual(len(deliveries), 3)
        self.assertEqual(deliveries[-1]["handoff_id"], hid1)
        self.assertEqual(deliveries[-1]["attempt_number"], 3)
        self.assertEqual(scan_2400["decisions"][hid2]["reason"], "acked")

        # +3600s: hid1 reached attempt cap (3), hid2 acked -> 0 further reminders.
        clock.advance(1200)
        scan_3600 = coord2.scan_once()
        self.assertEqual(len(deliveries), 3)
        self.assertEqual(scan_3600["decisions"][hid1]["reason"], "attempt_cap")
        self.assertEqual(scan_3600["decisions"][hid2]["reason"], "acked")

    def test_05_multi_board_source_parity_and_restart_monitoring(self) -> None:
        """Intended boards and Slack/A2A/CLI/absent sources are scanned equally, including after restart."""
        self._assert_existing_controls_then_scan_capability()

        clock = handoff.SyntheticClock(BASE_TS)
        snaps = [
            _make_snapshot(
                board_identity=BOARD_MAIN,
                tenant=TENANT_MAIN,
                task=_make_task(task_id=TASK_MAIN, assignee=OWNER_RORY, tenant=TENANT_MAIN, current_run_id=10, source=None),
                runs=(_make_run(run_id=10, task_id=TASK_MAIN, profile=OWNER_RORY, source=None),),
            ),
            _make_snapshot(
                board_identity=BOARD_MAIN,
                tenant=TENANT_MAIN,
                task=_make_task(task_id=TASK_ALT, assignee=OWNER_RORY, tenant=TENANT_MAIN, current_run_id=11, source="slack"),
                runs=(_make_run(run_id=11, task_id=TASK_ALT, profile=OWNER_RORY, source="slack"),),
            ),
            _make_snapshot(
                board_identity=BOARD_ALT,
                tenant=None,
                task=_make_task(task_id=TASK_THIRD, assignee=OWNER_SANDRA, tenant=None, current_run_id=12, source="a2a"),
                runs=(_make_run(run_id=12, task_id=TASK_THIRD, profile=OWNER_SANDRA, source="a2a"),),
            ),
            _make_snapshot(
                board_identity=BOARD_ALT,
                tenant=None,
                task=_make_task(task_id=TASK_FOURTH, assignee=OWNER_SANDRA, tenant=None, current_run_id=13, source="cli"),
                runs=(_make_run(run_id=13, task_id=TASK_FOURTH, profile=OWNER_SANDRA, source="cli"),),
            ),
            _make_snapshot(
                board_identity=BOARD_ROGUE,
                tenant=None,
                task=_make_task(task_id=TASK_ROGUE, assignee=OWNER_RORY, tenant=None, current_run_id=14, source="slack"),
                runs=(_make_run(run_id=14, task_id=TASK_ROGUE, profile=OWNER_RORY, source="slack"),),
            ),
        ]
        by_key = {(s.board_identity, s.tenant, s.task.id): s for s in snaps}
        approved = (
            cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),
            cp.ApprovedBoardScope(BOARD_ALT, None),
        )
        deliveries: list[dict[str, object]] = []
        _, ledger1 = self._open_ledger("t05_ledger.sqlite3")
        scan_rt1 = watchdog.OfflineScanRuntime(
            ledger=ledger1,
            shard_id="multi-board-shard",
            scanner_id="scanner-mb-1",
            approved_scopes=approved,
            clock=clock.now,
            snapshot_provider=lambda: tuple(snaps),
            snapshot_revalidator=lambda b, t, tid: by_key.get((b, t, tid)),
            route_resolver=self._make_verified_route_resolver(
                {
                    OWNER_RORY: ("route-rory", "syn"),
                    OWNER_SANDRA: ("route-sandra", "syn"),
                }
            ),
            delivery_sink=self._make_recording_sink(deliveries),
            dispatcher_guard=lambda: (True, "ok"),
        )
        coord1 = watchdog.H1Coordinator(scan_runtime=scan_rt1)

        clock.advance(900)
        res1 = coord1.scan_once(respect_cadence=False)
        self.assertIs(res1["ok"], True)
        self.assertEqual(len(deliveries), 4, "All 4 approved-board cards across None/slack/a2a/cli must fire once")
        delivered_tasks = {d["task_id"] for d in deliveries}
        self.assertEqual(delivered_tasks, {TASK_MAIN, TASK_ALT, TASK_THIRD, TASK_FOURTH})
        self.assertNotIn(TASK_ROGUE, delivered_tasks)

        # Verify source invariance: changing a card's source after restart keeps identical episode_key (deduped),
        # while a new preexisting running card discovered after restart fires once.
        coord1.shutdown(now_ts=clock.now())
        new_preexisting = _make_snapshot(
            board_identity=BOARD_ALT,
            tenant=None,
            task=_make_task(task_id="t_4a1b2c06", assignee=OWNER_SANDRA, tenant=None, current_run_id=15, source=""),
            runs=(_make_run(run_id=15, task_id="t_4a1b2c06", profile=OWNER_SANDRA, started_at=BASE_TS + 100, source=""),),
        )
        snaps_after = [
            _make_snapshot(
                board_identity=BOARD_MAIN,
                tenant=TENANT_MAIN,
                task=_make_task(task_id=TASK_MAIN, assignee=OWNER_RORY, tenant=TENANT_MAIN, current_run_id=10, source="cli"),
                runs=(_make_run(run_id=10, task_id=TASK_MAIN, profile=OWNER_RORY, source="cli"),),
            ),
            new_preexisting,
        ]
        by_key_after = {(s.board_identity, s.tenant, s.task.id): s for s in snaps_after}
        _, ledger2 = self._open_ledger("t05_ledger.sqlite3", initialize=False)
        scan_rt2 = watchdog.OfflineScanRuntime(
            ledger=ledger2,
            shard_id="multi-board-shard",
            scanner_id="scanner-mb-2",
            approved_scopes=approved,
            clock=clock.now,
            snapshot_provider=lambda: tuple(snaps_after),
            snapshot_revalidator=lambda b, t, tid: by_key_after.get((b, t, tid)),
            route_resolver=self._make_verified_route_resolver(
                {OWNER_RORY: ("route-rory", "syn"), OWNER_SANDRA: ("route-sandra", "syn")}
            ),
            delivery_sink=self._make_recording_sink(deliveries),
            dispatcher_guard=lambda: (True, "ok"),
        )
        coord2 = watchdog.H1Coordinator(scan_runtime=scan_rt2)
        clock.advance(600)
        res2 = coord2.scan_once(respect_cadence=False)
        self.assertIs(res2["ok"], True)
        self.assertEqual(len(deliveries), 5)
        self.assertEqual(deliveries[-1]["task_id"], "t_4a1b2c06")
        self.assertEqual(deliveries[-1]["recipient_id"], OWNER_SANDRA)

    def test_06_cadence_600s_no_overlap_no_bursts_concurrency_and_shutdown(self) -> None:
        """Absolute 600s cadence, no catch-up bursts, no re-entrant overlap, shard fencing, clean shutdown."""
        self._assert_existing_controls_then_scan_capability()

        clock = handoff.SyntheticClock(BASE_TS)
        snap = _make_snapshot()
        deliveries: list[dict[str, object]] = []
        overlap_results: list[dict[str, object]] = []
        coord_box: list[watchdog.H1Coordinator] = []

        def _sink_with_overlap(req):
            if not overlap_results and coord_box:
                overlap_results.append(coord_box[0].scan_once(respect_cadence=False))
            return watchdog.DeliveryOutcome(
                status="accepted",
                receipt_id=f"syn-ov-{len(deliveries)}",
                send_nonce=req.send_nonce,
                live_receipt=False,
            )

        _, ledger1 = self._open_ledger("t06_ledger.sqlite3")
        scan_rt1 = watchdog.OfflineScanRuntime(
            ledger=ledger1,
            shard_id=BOARD_MAIN,
            scanner_id="scanner-primary",
            approved_scopes=(cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),),
            clock=clock.now,
            snapshot_provider=lambda: (snap,),
            snapshot_revalidator=lambda b, t, tid: snap,
            route_resolver=self._make_verified_route_resolver({OWNER_RORY: ("route-rory", "syn")}),
            delivery_sink=self._make_recording_sink(deliveries, outcome_fn=lambda req, _n: _sink_with_overlap(req)),
            dispatcher_guard=lambda: (True, "ok"),
            cadence_anchor_ts=BASE_TS,
        )
        coord1 = watchdog.H1Coordinator(scan_runtime=scan_rt1)
        coord_box.append(coord1)

        # Before first 600s tick: cadence_not_due.
        clock.advance(599)
        early = coord1.scan_once()
        self.assertIs(early["ok"], True)
        self.assertIs(early["scanned"], False)
        self.assertEqual(early["skipped_reason"], "cadence_not_due")
        self.assertEqual(early["next_scan_at"], BASE_TS + 600)

        # Giant jump to +2400s: runs EXACTLY ONE scan (no catch-up bursts), next_scan_at jumps to +3000.
        clock.advance(1801)
        burst_check = coord1.scan_once()
        self.assertIs(burst_check["ok"], True)
        self.assertIs(burst_check["scanned"], True)
        self.assertEqual(burst_check["next_scan_at"], BASE_TS + 3000)
        self.assertEqual(len(deliveries), 1)
        # Re-entrant overlap call during delivery was blocked cleanly.
        self.assertEqual(len(overlap_results), 1)
        self.assertIs(overlap_results[0]["scanned"], False)
        self.assertEqual(overlap_results[0]["skipped_reason"], "scan_in_progress")

        # Immediate second call at same timestamp is skipped until next absolute 600s tick.
        no_burst_2 = coord1.scan_once()
        self.assertIs(no_burst_2["scanned"], False)
        self.assertEqual(no_burst_2["skipped_reason"], "cadence_not_due")

        # Competing scanner on same shard while primary lease is still active is fenced out.
        _, ledger_comp = self._open_ledger("t06_ledger.sqlite3", initialize=False)
        comp_deliveries: list[dict[str, object]] = []
        scan_rt_comp = watchdog.OfflineScanRuntime(
            ledger=ledger_comp,
            shard_id=BOARD_MAIN,
            scanner_id="scanner-competing",
            approved_scopes=(cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),),
            clock=clock.now,
            snapshot_provider=lambda: (snap,),
            snapshot_revalidator=lambda b, t, tid: snap,
            route_resolver=self._make_verified_route_resolver({OWNER_RORY: ("route-rory", "syn")}),
            delivery_sink=self._make_recording_sink(comp_deliveries),
            dispatcher_guard=lambda: (True, "ok"),
        )
        coord_comp = watchdog.H1Coordinator(scan_runtime=scan_rt_comp)
        fenced = coord_comp.scan_once(respect_cadence=False)
        self.assertIs(fenced["ok"], True)
        self.assertIs(fenced["scanned"], False)
        self.assertEqual(fenced["skipped_reason"], "shard_busy")
        self.assertEqual(len(comp_deliveries), 0)

        # Shutdown stops scanner cleanly, quiesces shard, and rejects future scans.
        shut = coord1.shutdown(now_ts=clock.now())
        self.assertIs(shut["ok"], True)
        self.assertTrue(coord1.is_stopped)
        after_shut = coord1.scan_once(respect_cadence=False)
        self.assertIs(after_shut["ok"], False)
        self.assertEqual(after_shut["code"], "scanner_stopped")

    def test_07_revalidation_skips_holds_approvals_scheduled_deps_and_stale_observations(self) -> None:
        """Skip holds/approvals/scheduled/deps and abort on stale observations during pre-delivery revalidation."""
        self._assert_existing_controls_then_scan_capability()

        clock = handoff.SyntheticClock(BASE_TS + 1200)
        approved = (cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),)
        deliveries: list[dict[str, object]] = []

        # Part A: Direct scan skips.
        skipped_snaps = (
            _make_snapshot(
                task=_make_task(task_id="t_aa000001", current_run_id=1),
                runs=(_make_run(run_id=1, task_id="t_aa000001"),),
                comments=(_make_comment(1, "[manual-wait run=1 hold] waiting", created_at=BASE_TS + 10, task_id="t_aa000001"),),
            ),
            _make_snapshot(
                task=_make_task(task_id="t_aa000002", current_run_id=2),
                runs=(_make_run(run_id=2, task_id="t_aa000002"),),
                comments=(_make_comment(1, "[manual-wait run=2 approval] need review", created_at=BASE_TS + 10, task_id="t_aa000002"),),
            ),
            _make_snapshot(
                task=_make_task(task_id="t_aa000003", current_run_id=3, scheduled_until=BASE_TS + 9999),
                runs=(_make_run(run_id=3, task_id="t_aa000003"),),
            ),
            _make_snapshot(
                task=_make_task(task_id="t_aa000004", current_run_id=4),
                runs=(_make_run(run_id=4, task_id="t_aa000004"),),
                unsatisfied_parents=("t_ff000001",),
            ),
        )
        _, ledger_a = self._open_ledger("t07a_ledger.sqlite3")
        rt_a = watchdog.OfflineScanRuntime(
            ledger=ledger_a,
            shard_id=BOARD_MAIN,
            scanner_id="scanner-skips",
            approved_scopes=approved,
            clock=clock.now,
            snapshot_provider=lambda: skipped_snaps,
            snapshot_revalidator=lambda b, t, tid: next((s for s in skipped_snaps if s.task.id == tid), None),
            route_resolver=self._make_verified_route_resolver({OWNER_RORY: ("route-rory", "syn")}),
            delivery_sink=self._make_recording_sink(deliveries),
            dispatcher_guard=lambda: (True, "ok"),
        )
        res_a = watchdog.H1Coordinator(scan_runtime=rt_a).scan_once(respect_cadence=False)
        self.assertIs(res_a["ok"], True)
        self.assertEqual(len(deliveries), 0)
        reasons = {c["task_id"]: c["predicate_reason"] for c in res_a["cards"]}
        self.assertEqual(reasons["t_aa000001"], "waiting_hold")
        self.assertEqual(reasons["t_aa000002"], "waiting_approval")
        self.assertEqual(reasons["t_aa000003"], "task_scheduled")
        self.assertEqual(reasons["t_aa000004"], "unsatisfied_parents")

        # Part B: Stale observations caught by pre-delivery revalidation (reassignment, release, run change, hold, progress).
        reval_cases = (
            (
                "reassignment",
                _make_snapshot(
                    task=_make_task(assignee=OWNER_SANDRA, claim_lock="manual:sandra"),
                    runs=(_make_run(profile=OWNER_SANDRA, claim_lock="manual:sandra"),),
                ),
            ),
            (
                "released",
                _make_snapshot(
                    task=_make_task(status="scheduled"),
                    runs=(_make_run(status="released", ended_at=BASE_TS + 1100, outcome="paused"),),
                ),
            ),
            (
                "run_change",
                _make_snapshot(
                    task=_make_task(current_run_id=243),
                    runs=(
                        _make_run(run_id=242, status="done", ended_at=BASE_TS + 1000, outcome="released"),
                        _make_run(run_id=243, started_at=BASE_TS + 1050),
                    ),
                ),
            ),
            (
                "late_hold",
                _make_snapshot(
                    comments=(_make_comment(9, "[manual-wait run=242 hold] hold added mid-scan", created_at=BASE_TS + 1190),),
                ),
            ),
            (
                "late_progress",
                _make_snapshot(
                    comments=(_make_comment(10, "[manual-progress run=242] fixed parser bug", created_at=BASE_TS + 1190),),
                ),
            ),
        )
        initial_snap = _make_snapshot()
        for label, mutated_snap in reval_cases:
            with self.subTest(revalidation_case=label):
                case_deliveries: list[dict[str, object]] = []
                _, case_ledger = self._open_ledger(f"t07_{label}.sqlite3")
                case_rt = watchdog.OfflineScanRuntime(
                    ledger=case_ledger,
                    shard_id=BOARD_MAIN,
                    scanner_id=f"scanner-{label}",
                    approved_scopes=approved,
                    clock=clock.now,
                    snapshot_provider=lambda: (initial_snap,),
                    snapshot_revalidator=lambda b, t, tid, m=mutated_snap: m,
                    route_resolver=self._make_verified_route_resolver(
                        {OWNER_RORY: ("route-rory", "syn"), OWNER_SANDRA: ("route-sandra", "syn")}
                    ),
                    delivery_sink=self._make_recording_sink(case_deliveries),
                    dispatcher_guard=lambda: (True, "ok"),
                )
                case_res = watchdog.H1Coordinator(scan_runtime=case_rt).scan_once(respect_cadence=False)
                self.assertIs(case_res["ok"], True, case_res)
                self.assertEqual(len(case_deliveries), 0, f"Revalidation must abort delivery on {label}")
                ep_key = case_res["cards"][0]["episode_key"]
                self.assertIsNone(
                    case_ledger.inspect_episode(ep_key),
                    f"Discarded stale pending reservation for {label} must not persist as sending/accepted",
                )

    def test_08_fail_closed_routes_ambiguity_retry_backoff_1_2_4_unknown_and_config_disable(self) -> None:
        """Fail closed on missing/unverified routes, ambiguity, config disable, and dispatcher guards; retain 1/2/4 backoff & unknown."""
        self._assert_existing_controls_then_scan_capability()

        approved = (cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),)
        snap = _make_snapshot()

        # 1. Missing route, unverified route, mismatched assignee route, duplicate ambiguous snapshot -> 0 deliveries + exact reason codes.
        for label, provider, resolver, exp_pred_reason, exp_reval_status, exp_delivery_status in (
            (
                "missing_route",
                lambda: (snap,),
                lambda *a: None,
                "eligible_stale",
                "route_unavailable",
                "unavailable",
            ),
            (
                "unverified_route",
                lambda: (snap,),
                lambda *a: watchdog.VerifiedAssigneeRoute(
                    assignee_id=OWNER_RORY, route_id="r1", channel="syn", authority_verified=False
                ),
                "eligible_stale",
                "route_unverified",
                "unavailable",
            ),
            (
                "wrong_assignee_route",
                lambda: (snap,),
                lambda *a: watchdog.VerifiedAssigneeRoute(
                    assignee_id=OWNER_SANDRA, route_id="r2", channel="syn", authority_verified=True
                ),
                "eligible_stale",
                "route_assignee_mismatch",
                "unavailable",
            ),
            (
                "duplicate_ambiguous_snapshot",
                lambda: (snap, snap),
                self._make_verified_route_resolver({OWNER_RORY: ("r1", "syn")}),
                "ambiguous_duplicate_snapshot",
                "ambiguous_duplicate_snapshot",
                "not_attempted",
            ),
        ):
            with self.subTest(fail_closed=label):
                clk = handoff.SyntheticClock(BASE_TS + 1200)
                dels: list[dict[str, object]] = []
                _, ldg = self._open_ledger(f"t08_fc_{label}.sqlite3")
                rt = watchdog.OfflineScanRuntime(
                    ledger=ldg,
                    shard_id=BOARD_MAIN,
                    scanner_id=f"scanner-{label}",
                    approved_scopes=approved,
                    clock=clk.now,
                    snapshot_provider=provider,
                    snapshot_revalidator=lambda b, t, tid: snap,
                    route_resolver=resolver,
                    delivery_sink=self._make_recording_sink(dels),
                    dispatcher_guard=lambda: (True, "ok"),
                )
                res = watchdog.H1Coordinator(scan_runtime=rt).scan_once(respect_cadence=False)
                self.assertIs(res["ok"], True)
                self.assertIs(res["scanned"], True)
                self.assertEqual(len(dels), 0, f"{label} must fail closed with zero delivery")
                self.assertEqual(len(res["cards"]), 1)
                card = res["cards"][0]
                self.assertEqual(card["predicate_reason"], exp_pred_reason)
                self.assertEqual(card["revalidation_status"], exp_reval_status)
                self.assertEqual(card["delivery_status"], exp_delivery_status)
                self.assertIsNone(card["committed_ledger_state"])
                if card["episode_key"] is not None:
                    self.assertIsNone(ldg.inspect_episode(card["episode_key"]))

        # 2. Proven transient non-send retries on 1, 2, 4 scan intervals then latches permanently.
        clk_r = handoff.SyntheticClock(BASE_TS + 900)
        dels_r: list[dict[str, object]] = []
        _, ldg_r = self._open_ledger("t08_retry.sqlite3")
        rt_r = watchdog.OfflineScanRuntime(
            ledger=ldg_r,
            shard_id=BOARD_MAIN,
            scanner_id="scanner-retry",
            approved_scopes=approved,
            clock=clk_r.now,
            snapshot_provider=lambda: (snap,),
            snapshot_revalidator=lambda b, t, tid: snap,
            route_resolver=self._make_verified_route_resolver({OWNER_RORY: ("r-rory", "syn")}),
            delivery_sink=self._make_recording_sink(
                dels_r,
                outcome_fn=lambda req, n: watchdog.DeliveryOutcome(
                    status="transient_non_send",
                    proven_non_send=True,
                    reason=f"pre_connect_err_{n}",
                    live_receipt=False,
                ),
            ),
            dispatcher_guard=lambda: (True, "ok"),
        )
        coord_r = watchdog.H1Coordinator(scan_runtime=rt_r)

        for expected_retry, expected_backoff in ((1, 1), (2, 2), (3, 4)):
            res = coord_r.scan_once(respect_cadence=False)
            card = res["cards"][0]
            self.assertEqual(card["committed_ledger_state"], "retry_wait")
            self.assertEqual(card["retry_count"], expected_retry)
            self.assertEqual(card["backoff_intervals"], expected_backoff)
            self.assertEqual(len(dels_r), expected_retry)

            # 1s before backoff due -> blocked.
            clk_r.advance(expected_backoff * SCAN_CADENCE - 1)
            early = coord_r.scan_once(respect_cadence=False)
            self.assertEqual(early["cards"][0]["ledger_reserve_status"], "retry_backoff_active")
            self.assertEqual(len(dels_r), expected_retry)

            clk_r.advance(1)

        # 4th failure latches permanently.
        res_latch = coord_r.scan_once(respect_cadence=False)
        self.assertEqual(res_latch["cards"][0]["committed_ledger_state"], "latched")
        self.assertEqual(res_latch["cards"][0]["retry_count"], 4)
        self.assertEqual(len(dels_r), 4)

        clk_r.advance(10 * SCAN_CADENCE)
        res_after_latch = coord_r.scan_once(respect_cadence=False)
        self.assertEqual(res_after_latch["cards"][0]["ledger_reserve_status"], "unresolved_latched")
        self.assertEqual(len(dels_r), 4)

        # 3. Malformed/mismatched receipt & unproven non-send fail closed to unknown (never replay!).
        for label, bad_outcome in (
            (
                "wrong_nonce",
                watchdog.DeliveryOutcome(
                    status="accepted", receipt_id="r-bad", send_nonce="wrong-nonce", live_receipt=False
                ),
            ),
            (
                "unproven_non_send",
                watchdog.DeliveryOutcome(
                    status="transient_non_send", proven_non_send=False, reason="mid_write_reset", live_receipt=False
                ),
            ),
        ):
            with self.subTest(unknown_case=label):
                clk_u = handoff.SyntheticClock(BASE_TS + 900)
                dels_u: list[dict[str, object]] = []
                _, ldg_u = self._open_ledger(f"t08_unk_{label}.sqlite3")
                rt_u = watchdog.OfflineScanRuntime(
                    ledger=ldg_u,
                    shard_id=BOARD_MAIN,
                    scanner_id=f"scanner-unk-{label}",
                    approved_scopes=approved,
                    clock=clk_u.now,
                    snapshot_provider=lambda: (snap,),
                    snapshot_revalidator=lambda b, t, tid: snap,
                    route_resolver=self._make_verified_route_resolver({OWNER_RORY: ("r-rory", "syn")}),
                    delivery_sink=self._make_recording_sink(dels_u, outcome_fn=lambda req, n, o=bad_outcome: o),
                    dispatcher_guard=lambda: (True, "ok"),
                )
                coord_u = watchdog.H1Coordinator(scan_runtime=rt_u)
                r1 = coord_u.scan_once(respect_cadence=False)
                self.assertEqual(r1["cards"][0]["committed_ledger_state"], "unknown")
                self.assertEqual(len(dels_u), 1)
                clk_u.advance(1200)
                r2 = coord_u.scan_once(respect_cadence=False)
                self.assertEqual(r2["cards"][0]["ledger_reserve_status"], "unresolved_unknown")
                self.assertEqual(len(dels_u), 1, f"{label} must never blindly replay")

        # 4. missing_auth_or_config -> deferred_disabled, next scan disabled_missing_config (0 sends), then repair resumes.
        with self.subTest(config_disable="missing_auth_or_config_and_repair"):
            clk_cfg = handoff.SyntheticClock(BASE_TS + 900)
            dels_cfg: list[dict[str, object]] = []
            config_ok = [False]

            def _cfg_outcome(req, n):
                if not config_ok[0]:
                    return watchdog.DeliveryOutcome(
                        status="missing_auth_or_config",
                        proven_non_send=True,
                        reason="missing_delivery_token",
                        live_receipt=False,
                    )
                return watchdog.DeliveryOutcome(
                    status="accepted",
                    receipt_id=f"syn-repaired-{n}",
                    send_nonce=req.send_nonce,
                    live_receipt=False,
                )

            _, ldg_cfg = self._open_ledger("t08_cfg_disable.sqlite3")
            rt_cfg = watchdog.OfflineScanRuntime(
                ledger=ldg_cfg,
                shard_id=BOARD_MAIN,
                scanner_id="scanner-cfg",
                approved_scopes=approved,
                clock=clk_cfg.now,
                snapshot_provider=lambda: (snap,),
                snapshot_revalidator=lambda b, t, tid: snap,
                route_resolver=self._make_verified_route_resolver({OWNER_RORY: ("r-rory", "syn")}),
                delivery_sink=self._make_recording_sink(dels_cfg, outcome_fn=_cfg_outcome),
                dispatcher_guard=lambda: (True, "ok"),
            )
            coord_cfg = watchdog.H1Coordinator(scan_runtime=rt_cfg)

            r_cfg1 = coord_cfg.scan_once(respect_cadence=False)
            self.assertIs(r_cfg1["ok"], True)
            self.assertEqual(len(dels_cfg), 1)
            c1 = r_cfg1["cards"][0]
            self.assertEqual(c1["delivery_status"], "missing_auth_or_config")
            self.assertEqual(c1["committed_ledger_state"], "deferred_disabled")
            ep_cfg = ldg_cfg.inspect_episode(c1["episode_key"])
            self.assertIsNotNone(ep_cfg)
            assert ep_cfg is not None
            self.assertEqual(ep_cfg.state, "deferred_disabled")
            self.assertTrue(ldg_cfg.diagnostics().disabled)

            # Next scan before repair must skip reservation with disabled_missing_config and 0 new sends.
            clk_cfg.advance(SCAN_CADENCE)
            r_cfg2 = coord_cfg.scan_once(respect_cadence=False)
            self.assertIs(r_cfg2["ok"], True)
            self.assertEqual(len(dels_cfg), 1)
            c2 = r_cfg2["cards"][0]
            self.assertEqual(c2["ledger_reserve_status"], "disabled_missing_config")
            self.assertEqual(c2["delivery_status"], "not_attempted")
            self.assertEqual(c2["committed_ledger_state"], "deferred_disabled")

            # Operator repairs config -> scan resumes and delivers accepted prompt.
            self.assertIs(
                ldg_cfg.repair_config(
                    operator=OWNER_SANDRA,
                    note="restored delivery credentials",
                    now_ts=clk_cfg.now(),
                ),
                True,
            )
            config_ok[0] = True
            clk_cfg.advance(SCAN_CADENCE)
            r_cfg3 = coord_cfg.scan_once(respect_cadence=False)
            self.assertIs(r_cfg3["ok"], True)
            self.assertEqual(len(dels_cfg), 2)
            c3 = r_cfg3["cards"][0]
            self.assertEqual(c3["ledger_reserve_status"], "reserved")
            self.assertEqual(c3["delivery_status"], "accepted")
            self.assertEqual(c3["committed_ledger_state"], "accepted")
            ep_cfg_done = ldg_cfg.inspect_episode(c3["episode_key"])
            self.assertIsNotNone(ep_cfg_done)
            assert ep_cfg_done is not None
            self.assertEqual(ep_cfg_done.state, "accepted")

        # 5. dispatcher_guard=False fail-closed coverage: scan-entry skip, late card pre-delivery flip, H1 pre-delivery abort.
        with self.subTest(dispatcher_guard="scan_entry_skip"):
            clk_g1 = handoff.SyntheticClock(BASE_TS + 900)
            dels_g1: list[dict[str, object]] = []
            _, ldg_g1 = self._open_ledger("t08_guard_entry.sqlite3")
            rt_g1 = watchdog.OfflineScanRuntime(
                ledger=ldg_g1,
                shard_id=BOARD_MAIN,
                scanner_id="scanner-guard-entry",
                approved_scopes=approved,
                clock=clk_g1.now,
                snapshot_provider=lambda: (snap,),
                snapshot_revalidator=lambda b, t, tid: snap,
                route_resolver=self._make_verified_route_resolver({OWNER_RORY: ("r-rory", "syn")}),
                delivery_sink=self._make_recording_sink(dels_g1),
                dispatcher_guard=lambda: (False, "dispatcher_lock_active"),
            )
            res_g1 = watchdog.H1Coordinator(scan_runtime=rt_g1).scan_once(respect_cadence=False)
            self.assertIs(res_g1["ok"], True)
            self.assertIs(res_g1["scanned"], False)
            self.assertEqual(res_g1["skipped_reason"], "dispatcher_lock_active")
            self.assertEqual(res_g1["cards"], [])
            self.assertEqual(res_g1["h1"], [])
            self.assertEqual(len(dels_g1), 0)

        with self.subTest(dispatcher_guard="late_card_pre_delivery_flip"):
            clk_g2 = handoff.SyntheticClock(BASE_TS + 900)
            dels_g2: list[dict[str, object]] = []
            guard_calls = [0]

            def _flip_after_entry() -> tuple[bool, str]:
                guard_calls[0] += 1
                if guard_calls[0] == 1:
                    return (True, "ok")
                return (False, "dispatcher_lock_acquired_mid_scan")

            _, ldg_g2 = self._open_ledger("t08_guard_card_flip.sqlite3")
            rt_g2 = watchdog.OfflineScanRuntime(
                ledger=ldg_g2,
                shard_id=BOARD_MAIN,
                scanner_id="scanner-guard-card",
                approved_scopes=approved,
                clock=clk_g2.now,
                snapshot_provider=lambda: (snap,),
                snapshot_revalidator=lambda b, t, tid: snap,
                route_resolver=self._make_verified_route_resolver({OWNER_RORY: ("r-rory", "syn")}),
                delivery_sink=self._make_recording_sink(dels_g2),
                dispatcher_guard=_flip_after_entry,
            )
            res_g2 = watchdog.H1Coordinator(scan_runtime=rt_g2).scan_once(respect_cadence=False)
            self.assertIs(res_g2["ok"], True)
            self.assertIs(res_g2["scanned"], True)
            self.assertEqual(len(dels_g2), 0)
            card_g2 = res_g2["cards"][0]
            self.assertEqual(card_g2["ledger_reserve_status"], "reserved")
            self.assertEqual(
                card_g2["revalidation_status"],
                "guard_suppressed:dispatcher_lock_acquired_mid_scan",
            )
            self.assertEqual(card_g2["delivery_status"], "not_attempted")
            self.assertIsNone(card_g2["committed_ledger_state"])
            self.assertIsNone(
                ldg_g2.inspect_episode(card_g2["episode_key"]),
                "Late pre-delivery guard flip must discard pending reservation and persist no accepted row",
            )

        with self.subTest(dispatcher_guard="h1_pre_delivery_abort"):
            clk_g3 = handoff.SyntheticClock(BASE_TS)
            store_g3 = self._open_handoff_store("t08_guard_h1.sqlite3")
            store_g3.seed_task(
                board_id=BOARD_MAIN,
                tenant_id=TENANT_MAIN,
                task_id=TASK_MAIN,
                current_manual_run_id=242,
                owner_id=OWNER_RORY,
                status="running",
                claim_token="manual:rory",
                eligible_recipients=(RECIPIENT_REBECCA,),
            )
            svc_g3 = handoff.OfflineHandoffService(store_g3, clk_g3)
            owner_ctx_g3 = self._make_principal(OWNER_RORY, grants=self._owner_grants())
            created = svc_g3.create_handoff(
                owner_ctx_g3,
                handoff.HandoffPayload(
                    request_id="req-guard-h1",
                    recipient_id=RECIPIENT_REBECCA,
                    report_kind="decision",
                    summary="Need review before dispatch",
                    completed="Prepared slice",
                    remaining="Await ACK",
                    next_action="ACK handoff",
                ),
            )
            hid_g3 = created.handoff_id
            assert created.notification.attempt_id is not None
            svc_g3.record_attempt_result(
                owner_ctx_g3,
                handoff_id=hid_g3,
                attempt_id=created.notification.attempt_id,
                outcome="delivered_unacked",
                detail="initial_send",
            )
            h1_rt_g3 = watchdog.OfflineH1Runtime(
                service=svc_g3,
                principal_resolver=lambda: owner_ctx_g3,
            )
            waiting_snap_g3 = _make_snapshot(
                comments=(
                    _make_comment(
                        1,
                        "[manual-wait run=242 approval] awaiting handoff ack",
                        created_at=BASE_TS + 1,
                    ),
                ),
            )
            dels_g3: list[dict[str, object]] = []
            h1_guard_calls = [0]

            def _flip_for_h1() -> tuple[bool, str]:
                h1_guard_calls[0] += 1
                if h1_guard_calls[0] == 1:
                    return (True, "ok")
                return (False, "dispatcher_guard_tripped_h1")

            _, ldg_g3 = self._open_ledger("t08_guard_h1_ledger.sqlite3")
            rt_g3 = watchdog.OfflineScanRuntime(
                ledger=ldg_g3,
                shard_id=BOARD_MAIN,
                scanner_id="scanner-guard-h1",
                approved_scopes=approved,
                clock=clk_g3.now,
                snapshot_provider=lambda: (waiting_snap_g3,),
                snapshot_revalidator=lambda b, t, tid: waiting_snap_g3,
                route_resolver=self._make_verified_route_resolver(
                    {RECIPIENT_REBECCA: ("route-rebecca", "syn-h1")}
                ),
                delivery_sink=self._make_recording_sink(dels_g3),
                dispatcher_guard=_flip_for_h1,
            )
            coord_g3 = watchdog.H1Coordinator(offline_runtime=h1_rt_g3, scan_runtime=rt_g3)
            clk_g3.advance(1200)
            res_g3 = coord_g3.scan_once(respect_cadence=False)
            self.assertIs(res_g3["ok"], True)
            self.assertIs(res_g3["scanned"], True)
            self.assertEqual(len(dels_g3), 0, "H1 pre-delivery guard abort must send 0 deliveries")
            self.assertIn(hid_g3, res_g3["decisions"])
            dec_g3 = res_g3["decisions"][hid_g3]
            self.assertEqual(dec_g3["delivery_status"], "aborted_revalidation")
            self.assertIs(dec_g3["delivered"], False)
            self.assertEqual(dec_g3["attempt_outcome"], "failed")
            self.assertEqual(dec_g3["attempt_detail"], "dispatcher_guard_tripped_h1")
            self.assertFalse(svc_g3.get_handoff(owner_ctx_g3, hid_g3).acked)

    def test_09_synthetic_normal_vs_missed_callback_comparison(self) -> None:
        """Compare paired normal callback (progress or close) vs missed callback on identical card fixture."""
        self._assert_existing_controls_then_scan_capability()

        def _run_arm(mode: str) -> dict[str, object]:
            clock = handoff.SyntheticClock(BASE_TS)
            store = self._open_handoff_store(f"t09_{mode}_h1.sqlite3")
            store.seed_task(
                board_id=BOARD_MAIN,
                tenant_id=TENANT_MAIN,
                task_id=TASK_MAIN,
                current_manual_run_id=242,
                owner_id=OWNER_RORY,
                status="running",
                claim_token="manual:rory",
                eligible_recipients=(RECIPIENT_REBECCA,),
            )
            svc = handoff.OfflineHandoffService(store, clock)
            owner_ctx = self._make_principal(OWNER_RORY, grants=self._owner_grants())
            insp_box: list[object] = [None]
            h1_rt = watchdog.OfflineH1Runtime(
                service=svc,
                principal_resolver=lambda: owner_ctx,
                inspection_resolver=lambda: insp_box[0],
            )
            snap_box = [_make_snapshot()]
            deliveries: list[dict[str, object]] = []
            _, ledger = self._open_ledger(f"t09_{mode}_ledger.sqlite3")
            scan_rt = watchdog.OfflineScanRuntime(
                ledger=ledger,
                shard_id=BOARD_MAIN,
                scanner_id=f"scanner-cb-{mode}",
                approved_scopes=(cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),),
                clock=clock.now,
                snapshot_provider=lambda: (snap_box[0],),
                snapshot_revalidator=lambda b, t, tid: snap_box[0],
                route_resolver=self._make_verified_route_resolver({OWNER_RORY: ("route-rory", "syn")}),
                delivery_sink=self._make_recording_sink(deliveries),
                dispatcher_guard=lambda: (True, "ok"),
                cadence_anchor_ts=BASE_TS,
            )
            ctx = _SyntheticPluginContext()
            coord = watchdog.register_h1_tools(ctx, offline_runtime=h1_rt, scan_runtime=scan_rt)

            # Simulated async work finishes at +400s.
            clock.advance(400)
            if mode == "normal_progress":
                res_p = ctx.call(
                    "kanban_progress",
                    {"board": BOARD_MAIN, "task_id": TASK_MAIN, "run_id": 242, "evidence": "callback landed: 12 tests passed"},
                )
                self.assertIs(res_p["progress"]["advanced"], True)
            elif mode == "normal_close":
                snap_box[0] = _make_snapshot(
                    task=_make_task(status="done"),
                    runs=(_make_run(status="done", ended_at=clock.now(), outcome="completed"),),
                )
            elif mode == "missed_callback":
                # Only a checked heartbeat without real progress or close.
                insp_box[0] = svc.inspect_task_for_heartbeat(owner_ctx, summary="checked awaiting callback")
                res_hb = ctx.call(
                    "kanban_manual_heartbeat",
                    {"board": BOARD_MAIN, "task_id": TASK_MAIN, "run_id": 242, "note": "still waiting"},
                )
                self.assertIs(res_hb["ok"], True)
            else:
                raise AssertionError(f"Unknown mode {mode}")

            # Scan at +600s.
            clock.advance(200)
            s600 = coord.scan_once()
            at_600 = list(deliveries)

            # Scan at +1200s.
            clock.advance(600)
            s1200 = coord.scan_once()
            at_1200 = list(deliveries)

            return {"s600": s600, "s1200": s1200, "at_600": at_600, "at_1200": at_1200}

        arm_progress = _run_arm("normal_progress")
        arm_close = _run_arm("normal_close")
        arm_missed = _run_arm("missed_callback")

        self.assertEqual(arm_progress["at_600"], [])
        self.assertEqual(arm_progress["at_1200"], [])
        self.assertEqual(arm_close["at_600"], [])
        self.assertEqual(arm_close["at_1200"], [])

        self.assertEqual(arm_missed["at_600"], [])
        self.assertEqual(len(arm_missed["at_1200"]), 1)
        self.assertEqual(arm_missed["at_1200"][0]["recipient_id"], OWNER_RORY)
        self.assertEqual(arm_missed["s1200"]["cards"][0]["committed_ledger_state"], "accepted")

    def test_10_shared_store_activity_lookup_disagreeing_stores_and_two_task_h1_reminders(self) -> None:
        """Shared-store multi-runtime lookup succeeds, disagreeing stores fail closed, and two-task H1 reminders route independently."""
        self._assert_existing_controls_then_scan_capability()

        approved = (cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),)

        # (a) t02-style fixture with SAME handoff store/service wrapped by two distinct OfflineH1Runtime objects.
        with self.subTest(case="shared_store_two_runtimes"):
            clock_a = handoff.SyntheticClock(BASE_TS)
            store_a = self._open_handoff_store("t10a_h1.sqlite3")
            store_a.seed_task(
                board_id=BOARD_MAIN,
                tenant_id=TENANT_MAIN,
                task_id=TASK_MAIN,
                current_manual_run_id=242,
                owner_id=OWNER_RORY,
                status="running",
                claim_token="manual:rory",
                eligible_recipients=(RECIPIENT_REBECCA,),
                personas=(PERSONA_BOT,),
            )
            svc_a = handoff.OfflineHandoffService(store_a, clock_a)
            owner_ctx_a = self._make_principal(OWNER_RORY, grants=self._owner_grants())
            h1_rt_primary = watchdog.OfflineH1Runtime(
                service=svc_a,
                principal_resolver=lambda: owner_ctx_a,
            )
            h1_rt_scan = watchdog.OfflineH1Runtime(
                service=svc_a,
                principal_resolver=lambda: owner_ctx_a,
            )
            self.assertIsNot(h1_rt_primary, h1_rt_scan)

            snap_a = _make_snapshot(
                task=_make_task(source=None, claim_expires_at=BASE_TS + 300),
                runs=(_make_run(source=None),),
            )
            dels_a: list[dict[str, object]] = []
            _, ldg_a = self._open_ledger("t10a_ledger.sqlite3")
            scan_rt_a = watchdog.OfflineScanRuntime(
                ledger=ldg_a,
                shard_id=BOARD_MAIN,
                scanner_id="scanner-t10a",
                approved_scopes=approved,
                clock=clock_a.now,
                snapshot_provider=lambda: (snap_a,),
                snapshot_revalidator=lambda b, t, tid: snap_a,
                route_resolver=self._make_verified_route_resolver({OWNER_RORY: ("route-rory", "syn")}),
                delivery_sink=self._make_recording_sink(dels_a),
                dispatcher_guard=lambda: (True, "ok"),
                h1_runtimes=(h1_rt_scan,),
            )
            ctx_a = _SyntheticPluginContext()
            coord_a = watchdog.register_h1_tools(ctx_a, offline_runtime=h1_rt_primary, scan_runtime=scan_rt_a)

            clock_a.advance(900)
            res_a = coord_a.scan_once(respect_cadence=False)
            self.assertIs(res_a["ok"], True, res_a)
            self.assertIs(res_a["scanned"], True)
            card_a = res_a["cards"][0]
            self.assertEqual(card_a["predicate_reason"], "eligible_stale")
            self.assertEqual(card_a["delivery_status"], "accepted")
            self.assertEqual(card_a["committed_ledger_state"], "accepted")
            self.assertEqual(len(dels_a), 1)
            self.assertEqual(dels_a[0]["recipient_id"], OWNER_RORY)

        # (b) Disagreeing-store negative control -> ambiguous_activity_state and 0 deliveries.
        with self.subTest(case="disagreeing_stores_ambiguous"):
            clock_b = handoff.SyntheticClock(BASE_TS)
            store_b1 = self._open_handoff_store("t10b_h1_1.sqlite3")
            store_b2 = self._open_handoff_store("t10b_h1_2.sqlite3")
            for st in (store_b1, store_b2):
                st.seed_task(
                    board_id=BOARD_MAIN,
                    tenant_id=TENANT_MAIN,
                    task_id=TASK_MAIN,
                    current_manual_run_id=242,
                    owner_id=OWNER_RORY,
                    status="running",
                    claim_token="manual:rory",
                    eligible_recipients=(RECIPIENT_REBECCA,),
                )
            svc_b1 = handoff.OfflineHandoffService(store_b1, clock_b)
            svc_b2 = handoff.OfflineHandoffService(store_b2, clock_b)
            owner_ctx_b = self._make_principal(OWNER_RORY, grants=self._owner_grants())
            clock_b.advance(100)
            prog_b2 = svc_b2.record_progress(owner_ctx_b, evidence="divergent progress in second store")
            self.assertIs(prog_b2.advanced, True)

            h1_rt_b1 = watchdog.OfflineH1Runtime(service=svc_b1, principal_resolver=lambda: owner_ctx_b)
            h1_rt_b2 = watchdog.OfflineH1Runtime(service=svc_b2, principal_resolver=lambda: owner_ctx_b)
            snap_b = _make_snapshot()
            dels_b: list[dict[str, object]] = []
            _, ldg_b = self._open_ledger("t10b_ledger.sqlite3")
            scan_rt_b = watchdog.OfflineScanRuntime(
                ledger=ldg_b,
                shard_id=BOARD_MAIN,
                scanner_id="scanner-t10b",
                approved_scopes=approved,
                clock=clock_b.now,
                snapshot_provider=lambda: (snap_b,),
                snapshot_revalidator=lambda b, t, tid: snap_b,
                route_resolver=self._make_verified_route_resolver({OWNER_RORY: ("route-rory", "syn")}),
                delivery_sink=self._make_recording_sink(dels_b),
                dispatcher_guard=lambda: (True, "ok"),
                h1_runtimes=(h1_rt_b2,),
            )
            coord_b = watchdog.H1Coordinator(offline_runtime=h1_rt_b1, scan_runtime=scan_rt_b)

            clock_b.advance(1100)
            res_b = coord_b.scan_once(respect_cadence=False)
            self.assertIs(res_b["ok"], True, res_b)
            self.assertIs(res_b["scanned"], True)
            card_b = res_b["cards"][0]
            self.assertIs(card_b["predicate_eligible"], False)
            self.assertEqual(card_b["predicate_reason"], "ambiguous_activity_state")
            self.assertEqual(card_b["delivery_status"], "not_attempted")
            self.assertEqual(len(dels_b), 0)

        # (c) Two-task H1 reminder scan through scan_runtime.h1_runtimes delivering to each task's verified recipient independently.
        with self.subTest(case="two_task_h1_reminders"):
            clock_c = handoff.SyntheticClock(BASE_TS)
            store_c = self._open_handoff_store("t10c_h1.sqlite3")
            store_c.seed_task(
                board_id=BOARD_MAIN,
                tenant_id=TENANT_MAIN,
                task_id=TASK_MAIN,
                current_manual_run_id=242,
                owner_id=OWNER_RORY,
                status="running",
                claim_token="manual:rory",
                eligible_recipients=(RECIPIENT_REBECCA,),
            )
            store_c.seed_task(
                board_id=BOARD_MAIN,
                tenant_id=TENANT_MAIN,
                task_id=TASK_ALT,
                current_manual_run_id=243,
                owner_id=OWNER_SANDRA,
                status="running",
                claim_token="manual:sandra",
                eligible_recipients=(OWNER_RORY,),
            )
            svc_c = handoff.OfflineHandoffService(store_c, clock_c)
            ctx_t1 = self._make_principal(
                OWNER_RORY, task_id=TASK_MAIN, manual_run_id=242, grants=self._owner_grants()
            )
            ctx_t2 = self._make_principal(
                OWNER_SANDRA, task_id=TASK_ALT, manual_run_id=243, grants=self._owner_grants()
            )
            ack_ctx_t1 = self._make_principal(
                RECIPIENT_REBECCA,
                task_id=TASK_MAIN,
                manual_run_id=242,
                grants=frozenset({handoff.GRANT_HANDOFF_ACK}),
            )

            h_t1 = svc_c.create_handoff(
                ctx_t1,
                handoff.HandoffPayload(
                    request_id="req-t10c-1",
                    recipient_id=RECIPIENT_REBECCA,
                    report_kind="intermediate",
                    summary="Task 1 slice ready",
                    completed="Task 1 built",
                    remaining="Task 1 verify",
                    next_action="ACK Task 1",
                ),
            )
            h_t2 = svc_c.create_handoff(
                ctx_t2,
                handoff.HandoffPayload(
                    request_id="req-t10c-2",
                    recipient_id=OWNER_RORY,
                    report_kind="decision",
                    summary="Task 2 decision ready",
                    completed="Task 2 drafted",
                    remaining="Task 2 approve",
                    next_action="ACK Task 2",
                ),
            )
            hid_1 = h_t1.handoff_id
            hid_2 = h_t2.handoff_id
            assert h_t1.notification.attempt_id is not None
            assert h_t2.notification.attempt_id is not None
            svc_c.record_attempt_result(
                ctx_t1,
                handoff_id=hid_1,
                attempt_id=h_t1.notification.attempt_id,
                outcome="delivered_unacked",
                detail="initial_send_t1",
            )
            svc_c.record_attempt_result(
                ctx_t2,
                handoff_id=hid_2,
                attempt_id=h_t2.notification.attempt_id,
                outcome="delivered_unacked",
                detail="initial_send_t2",
            )

            h1_rt_t1 = watchdog.OfflineH1Runtime(service=svc_c, principal_resolver=lambda: ctx_t1)
            h1_rt_t2 = watchdog.OfflineH1Runtime(service=svc_c, principal_resolver=lambda: ctx_t2)

            waiting_snaps = (
                _make_snapshot(
                    task=_make_task(task_id=TASK_MAIN, assignee=OWNER_RORY, current_run_id=242),
                    runs=(_make_run(run_id=242, task_id=TASK_MAIN, profile=OWNER_RORY),),
                    comments=(
                        _make_comment(
                            1,
                            "[manual-wait run=242 approval] awaiting ack",
                            created_at=BASE_TS + 1,
                            author=OWNER_RORY,
                            task_id=TASK_MAIN,
                        ),
                    ),
                ),
                _make_snapshot(
                    task=_make_task(task_id=TASK_ALT, assignee=OWNER_SANDRA, current_run_id=243),
                    runs=(_make_run(run_id=243, task_id=TASK_ALT, profile=OWNER_SANDRA),),
                    comments=(
                        _make_comment(
                            2,
                            "[manual-wait run=243 approval] awaiting ack",
                            created_at=BASE_TS + 1,
                            author=OWNER_SANDRA,
                            task_id=TASK_ALT,
                        ),
                    ),
                ),
            )
            snap_map = {s.task.id: s for s in waiting_snaps}
            dels_c: list[dict[str, object]] = []
            _, ldg_c = self._open_ledger("t10c_ledger.sqlite3")
            scan_rt_c = watchdog.OfflineScanRuntime(
                ledger=ldg_c,
                shard_id=BOARD_MAIN,
                scanner_id="scanner-t10c",
                approved_scopes=approved,
                clock=clock_c.now,
                snapshot_provider=lambda: waiting_snaps,
                snapshot_revalidator=lambda b, t, tid: snap_map.get(tid),
                route_resolver=self._make_verified_route_resolver(
                    {
                        RECIPIENT_REBECCA: ("route-rebecca", "syn-h1"),
                        OWNER_RORY: ("route-rory", "syn-h1"),
                    }
                ),
                delivery_sink=self._make_recording_sink(dels_c),
                dispatcher_guard=lambda: (True, "ok"),
                h1_runtimes=(h1_rt_t1, h1_rt_t2),
            )
            coord_c = watchdog.H1Coordinator(scan_runtime=scan_rt_c)

            clock_c.advance(1200)
            res_c1 = coord_c.scan_once(respect_cadence=False)
            self.assertIs(res_c1["ok"], True, res_c1)
            self.assertIs(res_c1["scanned"], True)
            self.assertEqual(len(res_c1["h1"]), 2)
            self.assertEqual(len(dels_c), 2)
            by_task = {d["task_id"]: d for d in dels_c}
            self.assertEqual(set(by_task.keys()), {TASK_MAIN, TASK_ALT})
            self.assertEqual(by_task[TASK_MAIN]["kind"], "h1_reminder")
            self.assertEqual(by_task[TASK_MAIN]["handoff_id"], hid_1)
            self.assertEqual(by_task[TASK_MAIN]["recipient_id"], RECIPIENT_REBECCA)
            self.assertEqual(by_task[TASK_MAIN]["route_id"], "route-rebecca")
            self.assertEqual(by_task[TASK_MAIN]["attempt_number"], 2)
            self.assertEqual(by_task[TASK_ALT]["kind"], "h1_reminder")
            self.assertEqual(by_task[TASK_ALT]["handoff_id"], hid_2)
            self.assertEqual(by_task[TASK_ALT]["recipient_id"], OWNER_RORY)
            self.assertEqual(by_task[TASK_ALT]["route_id"], "route-rory")
            self.assertEqual(by_task[TASK_ALT]["attempt_number"], 2)
            self.assertFalse(svc_c.get_handoff(ctx_t1, hid_1).acked)
            self.assertFalse(svc_c.get_handoff(ctx_t2, hid_2).acked)

            # ACK Task 1 only -> next due scan delivers reminder #2 (attempt #3) ONLY for Task 2.
            svc_c.ack_handoff(ack_ctx_t1, handoff_id=hid_1, origin_comment_id=h_t1.comment_id)
            clock_c.advance(1200)
            res_c2 = coord_c.scan_once(respect_cadence=False)
            self.assertIs(res_c2["ok"], True, res_c2)
            self.assertEqual(len(dels_c), 3)
            self.assertEqual(dels_c[-1]["task_id"], TASK_ALT)
            self.assertEqual(dels_c[-1]["handoff_id"], hid_2)
            self.assertEqual(dels_c[-1]["recipient_id"], OWNER_RORY)
            self.assertEqual(dels_c[-1]["attempt_number"], 3)
            self.assertEqual(res_c2["decisions"][hid_1]["reason"], "acked")

    def test_11_package_relative_import_clean_sys_path_and_unified_scan(self) -> None:
        """Importing watchdog under a synthetic package leaves sys.path/top-level sys.modules untouched and runs unified scan."""
        orig_sys_path = list(sys.path)
        top_names = ("watchdog", "card_predicate", "episode_ledger", "handoff")
        saved_modules = {name: sys.modules[name] for name in top_names if name in sys.modules}
        pkg_name = "_scan_pkg"
        pkg_conn: sqlite3.Connection | None = None
        pkg_store = None

        try:
            for name in top_names:
                sys.modules.pop(name, None)
            for key in list(sys.modules):
                if key == pkg_name or key.startswith(f"{pkg_name}."):
                    sys.modules.pop(key, None)

            repo_resolved = REPO_ROOT.resolve()
            cleaned_path: list[str] = []
            for entry in sys.path:
                if entry in ("", "."):
                    continue
                try:
                    if Path(entry).resolve() == repo_resolved:
                        continue
                except OSError:
                    pass
                cleaned_path.append(entry)
            sys.path[:] = cleaned_path
            path_snapshot = list(sys.path)
            importlib.invalidate_caches()

            pkg = types.ModuleType(pkg_name)
            pkg.__path__ = [str(REPO_ROOT)]
            pkg.__package__ = pkg_name
            pkg.__spec__ = importlib.machinery.ModuleSpec(pkg_name, loader=None, is_package=True)
            pkg.__spec__.submodule_search_locations = [str(REPO_ROOT)]
            sys.modules[pkg_name] = pkg

            pkg_watchdog = importlib.import_module(f"{pkg_name}.watchdog")

            # (i) sys.path must be completely unchanged after import.
            with self.subTest(check="sys_path_unchanged"):
                self.assertEqual(sys.path, path_snapshot)

            # (ii) None of top-level watchdog/card_predicate/episode_ledger/handoff appeared in sys.modules.
            with self.subTest(check="no_top_level_sys_modules"):
                leaked = [name for name in top_names if name in sys.modules]
                self.assertEqual(leaked, [], f"Top-level modules leaked into sys.modules: {leaked!r}")

            # (iii) Package submodules imported cleanly under synthetic package namespace.
            with self.subTest(check="package_submodules_clean"):
                self.assertEqual(pkg_watchdog.__name__, f"{pkg_name}.watchdog")
                self.assertEqual(pkg_watchdog.card_predicate.__name__, f"{pkg_name}.card_predicate")
                self.assertEqual(pkg_watchdog.episode_ledger.__name__, f"{pkg_name}.episode_ledger")
                self.assertEqual(pkg_watchdog.handoff.__name__, f"{pkg_name}.handoff")
                self.assertIs(sys.modules.get(f"{pkg_name}.card_predicate"), pkg_watchdog.card_predicate)
                self.assertIs(sys.modules.get(f"{pkg_name}.episode_ledger"), pkg_watchdog.episode_ledger)
                self.assertIs(sys.modules.get(f"{pkg_name}.handoff"), pkg_watchdog.handoff)
                self.assertIs(
                    pkg_watchdog.episode_ledger.CardDecision,
                    pkg_watchdog.card_predicate.CardDecision,
                )
                self.assertIs(
                    pkg_watchdog.episode_ledger.EpisodeIdentity,
                    pkg_watchdog.card_predicate.EpisodeIdentity,
                )

            # (iv) Unified scan_once() through _scan_pkg.watchdog delivers 1 prompt at +900s on disposable SQLite under TMPDIR/HOME.
            with self.subTest(check="unified_scan_delivers_at_900s"):
                pkg_cp = pkg_watchdog.card_predicate
                pkg_el = pkg_watchdog.episode_ledger
                pkg_h = pkg_watchdog.handoff

                pkg_clock = pkg_h.SyntheticClock(BASE_TS + 900)
                pkg_store = pkg_h.SQLiteHandoffStore(self._path("t11_pkg_h1.sqlite3"))
                pkg_store.seed_task(
                    board_id=BOARD_MAIN,
                    tenant_id=TENANT_MAIN,
                    task_id=TASK_MAIN,
                    current_manual_run_id=242,
                    owner_id=OWNER_RORY,
                    status="running",
                    claim_token="manual:rory",
                    eligible_recipients=(RECIPIENT_REBECCA,),
                )
                pkg_svc = pkg_h.OfflineHandoffService(pkg_store, pkg_clock)
                pkg_owner_ctx = pkg_h.PrincipalContext(
                    principal_id=OWNER_RORY,
                    scope=pkg_h.Scope(
                        board_id=BOARD_MAIN,
                        tenant_id=TENANT_MAIN,
                        task_id=TASK_MAIN,
                        manual_run_id=242,
                    ),
                    grants=frozenset(
                        {
                            pkg_h.GRANT_HANDOFF_SEND,
                            pkg_h.GRANT_REMINDER_SCAN,
                            pkg_h.GRANT_PROGRESS_WRITE,
                            pkg_h.GRANT_HEARTBEAT_WRITE,
                        }
                    ),
                )
                pkg_h1_rt = pkg_watchdog.OfflineH1Runtime(
                    service=pkg_svc,
                    principal_resolver=lambda: pkg_owner_ctx,
                )

                pkg_conn = sqlite3.connect(self._path("t11_pkg_ledger.sqlite3"), timeout=5.0, isolation_level="")
                pkg_conn.execute("PRAGMA journal_mode=DELETE")
                pkg_ledger = pkg_el.EpisodeLedger(
                    pkg_conn,
                    scan_interval_seconds=SCAN_CADENCE,
                    pre_send_lease_seconds=60,
                    scanner_lease_seconds=300,
                    initialize=True,
                )

                pkg_task = pkg_cp.TaskRow(
                    id=TASK_MAIN,
                    status="running",
                    assignee=OWNER_RORY,
                    tenant=TENANT_MAIN,
                    current_run_id=242,
                    claim_lock="manual:rory",
                    worker_pid=None,
                    scheduled_until=None,
                    goal_mode=False,
                    workflow_template_id=None,
                    claim_expires_at=None,
                    source=None,
                )
                pkg_run = pkg_cp.RunRow(
                    id=242,
                    task_id=TASK_MAIN,
                    status="running",
                    profile=OWNER_RORY,
                    claim_lock="manual:rory",
                    started_at=BASE_TS,
                    ended_at=None,
                    outcome=None,
                    worker_pid=None,
                    started_at_ns=None,
                    source=None,
                )
                pkg_snap = pkg_cp.CardSnapshot(
                    board_identity=BOARD_MAIN,
                    tenant=TENANT_MAIN,
                    task=pkg_task,
                    runs=(pkg_run,),
                    comments=(),
                    unsatisfied_parents=(),
                    board_archived=False,
                )

                pkg_deliveries: list[dict[str, object]] = []

                def _pkg_route_resolver(assignee_id, board_identity, tenant, task_id, run_id):
                    del board_identity, tenant, task_id, run_id
                    if assignee_id != OWNER_RORY:
                        return None
                    return pkg_watchdog.VerifiedAssigneeRoute(
                        assignee_id=OWNER_RORY,
                        route_id="route-rory-pkg",
                        channel="syn-pkg",
                        authority_verified=True,
                    )

                def _pkg_sink(req):
                    pkg_deliveries.append(
                        {
                            "task_id": req.task_id,
                            "recipient_id": req.recipient_id,
                            "route_id": req.route.route_id,
                            "send_nonce": req.send_nonce,
                        }
                    )
                    return pkg_watchdog.DeliveryOutcome(
                        status="accepted",
                        receipt_id=f"syn-pkg-{len(pkg_deliveries)}",
                        send_nonce=req.send_nonce,
                        proven_non_send=False,
                        reason="synthetic_accepted",
                        live_receipt=False,
                    )

                pkg_scan_rt = pkg_watchdog.OfflineScanRuntime(
                    ledger=pkg_ledger,
                    shard_id=BOARD_MAIN,
                    scanner_id="scanner-pkg",
                    approved_scopes=(pkg_cp.ApprovedBoardScope(BOARD_MAIN, TENANT_MAIN),),
                    clock=pkg_clock.now,
                    snapshot_provider=lambda: (pkg_snap,),
                    snapshot_revalidator=lambda b, t, tid: pkg_snap,
                    route_resolver=_pkg_route_resolver,
                    delivery_sink=_pkg_sink,
                    dispatcher_guard=lambda: (True, "ok"),
                )
                pkg_coord = pkg_watchdog.H1Coordinator(
                    offline_runtime=pkg_h1_rt,
                    scan_runtime=pkg_scan_rt,
                )
                res_pkg = pkg_coord.scan_once(respect_cadence=False)
                self.assertIs(res_pkg["ok"], True, res_pkg)
                self.assertIs(res_pkg["scanned"], True)
                self.assertEqual(len(pkg_deliveries), 1)
                self.assertEqual(pkg_deliveries[0]["recipient_id"], OWNER_RORY)
                card_pkg = res_pkg["cards"][0]
                self.assertEqual(card_pkg["delivery_status"], "accepted")
                self.assertEqual(card_pkg["committed_ledger_state"], "accepted")
                ep_pkg = pkg_ledger.inspect_episode(card_pkg["episode_key"])
                self.assertIsNotNone(ep_pkg)
                assert ep_pkg is not None
                self.assertEqual(ep_pkg.state, "accepted")
                shut_pkg = pkg_coord.shutdown(now_ts=pkg_clock.now())
                self.assertIs(shut_pkg["ok"], True)
        finally:
            if pkg_store is not None:
                try:
                    pkg_store.close()
                except Exception:
                    pass
            if pkg_conn is not None:
                try:
                    pkg_conn.close()
                except Exception:
                    pass
            for key in list(sys.modules):
                if key == pkg_name or key.startswith(f"{pkg_name}."):
                    sys.modules.pop(key, None)
            for name in top_names:
                sys.modules.pop(name, None)
            sys.modules.update(saved_modules)
            sys.path[:] = orig_sys_path
            importlib.invalidate_caches()


if __name__ == "__main__":
    unittest.main()
