"""Offline I2 activity tests for kanban_progress and kanban_manual_heartbeat (stdlib only).

Distinction between static and runtime checks:
- Manifest (`plugin.yaml`) and entrypoint (`__init__.py`) checks are static only
  because `__init__.py` imports host `hermes_cli.*` modules at top level.
- Handler behavior is measured directly against the separable product registration
  (`watchdog.register_h1_tools`) backed by the accepted `handoff.OfflineHandoffService`,
  existing synthetic helpers, and disposable SQLite fixtures under `TMPDIR`.
- No host registration, live authority, or D2 watcher loop behavior is claimed.
"""

from __future__ import annotations

import ast
import contextlib
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
MANIFEST_PATH = REPO_ROOT / "plugin.yaml"
ENTRYPOINT_PATH = REPO_ROOT / "__init__.py"

SYN_BOARD = "board-syn-act"
SYN_TENANT = "tenant-syn-act"
SYN_TASK_VAL = "t_aa100001"
SYN_TASK_HB = "t_bb100002"
SYN_TASK_PROG = "t_cc100003"

SYN_OWNER = "principal-owner-act"
SYN_RECIPIENT = "principal-recip-act"
SYN_OTHER = "principal-other-act"
SYN_PERSONA = "persona-syn-act"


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
    """Compact stdlib synthetic plugin registration context (strictly offline)."""

    def __init__(self) -> None:
        self.tools: dict[str, dict[str, object]] = {}

    def register_tool(self, **kwargs: object) -> None:
        name = str(kwargs["name"])
        if name in self.tools:
            raise AssertionError(f"Duplicate tool registration for {name!r}")
        self.tools[name] = dict(kwargs)

    def call(self, tool_name: str, args: object) -> dict[str, object]:
        entry = self.tools[tool_name]
        handler = entry["handler"]
        assert callable(handler)
        raw = handler(args)
        assert isinstance(raw, str), f"{tool_name} must return a JSON string"
        parsed = json.loads(raw)
        assert isinstance(parsed, dict)
        return parsed


class ActivityOfflineTests(unittest.TestCase):
    """Offline I2 suite for kanban_progress and kanban_manual_heartbeat."""

    def setUp(self) -> None:
        tmpdir_env = os.environ.get("TMPDIR")
        self.assertTrue(
            tmpdir_env,
            "TMPDIR must be set for disposable SQLite fixtures",
        )
        self._tmp = tempfile.TemporaryDirectory(dir=tmpdir_env, prefix="i2act_")
        self._stores: list[object] = []

    def tearDown(self) -> None:
        for store in reversed(self._stores):
            close_fn = getattr(store, "close", None)
            if callable(close_fn):
                close_fn()
        self._stores.clear()
        self._tmp.cleanup()

    def _db_path(self, filename: str) -> str:
        return os.path.join(self._tmp.name, filename)

    def _open_store(self, db_path: str):
        import handoff

        store = handoff.SQLiteHandoffStore(db_path)
        self._stores.append(store)
        return store

    def _make_principal(
        self,
        principal_id: str,
        *,
        task_id: str,
        grants: frozenset[str],
        board_id: str = SYN_BOARD,
        tenant_id: str = SYN_TENANT,
        manual_run_id: int = 1,
    ):
        import handoff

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

    def _assert_activity_registered_before_new_api(self) -> None:
        """Check retained H1 controls then assert activity tools via existing registration API."""
        import watchdog

        probe_ctx = _SyntheticPluginContext()
        watchdog.register_h1_tools(probe_ctx)

        for retained in ("kanban_handoff", "kanban_ack"):
            self.assertIn(
                retained,
                probe_ctx.tools,
                f"Retained H1 tool {retained!r} missing from register_h1_tools(ctx)",
            )
        self.assertNotIn(
            "kanban_heartbeat",
            probe_ctx.tools,
            "register_h1_tools(ctx) must never override native kanban_heartbeat",
        )
        for activity_tool in ("kanban_progress", "kanban_manual_heartbeat"):
            self.assertIn(
                activity_tool,
                probe_ctx.tools,
                f"Activity tool {activity_tool!r} missing from register_h1_tools(ctx): "
                f"{sorted(probe_ctx.tools.keys())!r}",
            )

    def _capture_db_state(self, db_path: str) -> dict[str, list[tuple[object, ...]]]:
        """Snapshot all protected SQLite tables for exact before/after comparisons."""
        tables = (
            "task_state",
            "task_principals",
            "comments",
            "handoff_events",
            "sender_retry_attempts",
            "sender_scan_state",
            "task_progress_evidence",
        )
        state: dict[str, list[tuple[object, ...]]] = {}
        with contextlib.closing(sqlite3.connect(db_path)) as conn:
            for table in tables:
                rows = conn.execute(f"SELECT * FROM {table}").fetchall()
                state[table] = [tuple(r) for r in rows]
        return state

    def test_01_manifest_and_entrypoint_preserve_controls_and_declare_activity_tools(
        self,
    ) -> None:
        """Static manifest & entrypoint check: retained controls first, then activity tools."""
        tools = _parse_manifest_provides_tools(MANIFEST_PATH)

        for retained in (
            "kanban_start",
            "kanban_pause",
            "kanban_resume",
            "kanban_finish",
            "kanban_handoff",
            "kanban_ack",
        ):
            self.assertIn(
                retained,
                tools,
                f"Retained tool {retained!r} missing from plugin.yaml provides_tools",
            )
        self.assertNotIn(
            "kanban_heartbeat",
            tools,
            "plugin.yaml must never override native kanban_heartbeat",
        )

        source = ENTRYPOINT_PATH.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(ENTRYPOINT_PATH))
        register_fn = next(
            (
                node
                for node in tree.body
                if isinstance(node, ast.FunctionDef) and node.name == "register"
            ),
            None,
        )
        self.assertIsNotNone(register_fn, "register(ctx) entrypoint missing from __init__.py")
        assert register_fn is not None
        literals = {
            node.value
            for node in ast.walk(register_fn)
            if isinstance(node, ast.Constant) and isinstance(node.value, str)
        }
        for action in ("start", "pause", "resume", "finish"):
            self.assertIn(action, literals)
        self.assertNotIn("kanban_heartbeat", literals)
        calls_h1_register = any(
            isinstance(node, ast.Call)
            and (
                (isinstance(node.func, ast.Name) and node.func.id == "register_h1_tools")
                or (
                    isinstance(node.func, ast.Attribute)
                    and node.func.attr == "register_h1_tools"
                )
            )
            for node in ast.walk(register_fn)
        )
        self.assertTrue(
            calls_h1_register,
            "register(ctx) in __init__.py must delegate to separable register_h1_tools(ctx)",
        )

        # Assert activity tools declared in actual plugin manifest.
        self.assertIn(
            "kanban_progress",
            tools,
            f"kanban_progress missing from plugin.yaml provides_tools: {tools!r}",
        )
        self.assertIn(
            "kanban_manual_heartbeat",
            tools,
            f"kanban_manual_heartbeat missing from plugin.yaml provides_tools: {tools!r}",
        )

    def test_02_separable_registration_schemas_and_missing_binding_fail_closed(
        self,
    ) -> None:
        """Verify actual registration, strict schemas, and fail-closed on missing bindings."""
        import handoff
        import watchdog

        ctx = _SyntheticPluginContext()
        watchdog.register_h1_tools(ctx)

        # Check retained controls first, then assert activity registration.
        self.assertIn("kanban_handoff", ctx.tools)
        self.assertIn("kanban_ack", ctx.tools)
        self.assertNotIn("kanban_heartbeat", ctx.tools)
        self.assertIn(
            "kanban_progress",
            ctx.tools,
            f"kanban_progress not registered by register_h1_tools: {sorted(ctx.tools)!r}",
        )
        self.assertIn(
            "kanban_manual_heartbeat",
            ctx.tools,
            f"kanban_manual_heartbeat not registered by register_h1_tools: {sorted(ctx.tools)!r}",
        )
        self.assertEqual(
            set(ctx.tools.keys()),
            {
                "kanban_handoff",
                "kanban_ack",
                "kanban_progress",
                "kanban_manual_heartbeat",
            },
        )

        # Schema checks for kanban_progress.
        prog_entry = ctx.tools["kanban_progress"]
        self.assertEqual(prog_entry["toolset"], "kanban")
        prog_schema = prog_entry["schema"]
        assert isinstance(prog_schema, dict)
        prog_params = prog_schema["parameters"]
        self.assertIs(prog_params["additionalProperties"], False)
        self.assertEqual(
            set(prog_params["properties"].keys()),
            {"board", "task_id", "run_id", "evidence"},
        )
        self.assertEqual(
            set(prog_params["required"]),
            {"board", "task_id", "run_id", "evidence"},
        )

        # Schema checks for kanban_manual_heartbeat.
        hb_entry = ctx.tools["kanban_manual_heartbeat"]
        self.assertEqual(hb_entry["toolset"], "kanban")
        hb_schema = hb_entry["schema"]
        assert isinstance(hb_schema, dict)
        hb_params = hb_schema["parameters"]
        self.assertIs(hb_params["additionalProperties"], False)
        self.assertEqual(
            set(hb_params["properties"].keys()),
            {"board", "task_id", "run_id", "note"},
        )
        self.assertEqual(
            set(hb_params["required"]),
            {"board", "task_id", "run_id", "note"},
        )

        # 1. Missing offline_runtime fails closed with unqualified_binding.
        res_prog = ctx.call(
            "kanban_progress",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_VAL,
                "run_id": 1,
                "evidence": "checked build output",
            },
        )
        self.assertIs(res_prog["ok"], False)
        self.assertEqual(res_prog["code"], "unqualified_binding")

        res_hb = ctx.call(
            "kanban_manual_heartbeat",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_VAL,
                "run_id": 1,
                "note": "still active",
            },
        )
        self.assertIs(res_hb["ok"], False)
        self.assertEqual(res_hb["code"], "unqualified_binding")

        # 2. Bound runtime with principal_resolver -> None fails closed without DB writes.
        db_path = self._db_path("missing_binding.sqlite3")
        store = self._open_store(db_path)
        store.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_VAL,
            current_manual_run_id=1,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="claim-act-unbind",
            eligible_recipients=(SYN_RECIPIENT,),
            personas=(SYN_PERSONA,),
        )
        clock = handoff.SyntheticClock(1_700_100_000)
        svc = handoff.OfflineHandoffService(store, clock)
        before = self._capture_db_state(db_path)

        ctx_null_principal = _SyntheticPluginContext()
        watchdog.register_h1_tools(
            ctx_null_principal,
            offline_runtime=watchdog.OfflineH1Runtime(
                service=svc,
                principal_resolver=lambda: None,
            ),
        )
        res_prog_np = ctx_null_principal.call(
            "kanban_progress",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_VAL,
                "run_id": 1,
                "evidence": "step 1 done",
            },
        )
        self.assertIs(res_prog_np["ok"], False)
        self.assertEqual(res_prog_np["code"], "unqualified_binding")

        res_hb_np = ctx_null_principal.call(
            "kanban_manual_heartbeat",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_VAL,
                "run_id": 1,
                "note": "alive",
            },
        )
        self.assertIs(res_hb_np["ok"], False)
        self.assertEqual(res_hb_np["code"], "unqualified_binding")

        # 3. Runtime with valid principal/grant but NO inspection binding fails closed on heartbeat.
        owner_hb_ctx = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_VAL,
            grants=frozenset({handoff.GRANT_HEARTBEAT_WRITE}),
        )
        ctx_no_insp_binding = _SyntheticPluginContext()
        watchdog.register_h1_tools(
            ctx_no_insp_binding,
            offline_runtime=watchdog.OfflineH1Runtime(
                service=svc,
                principal_resolver=lambda: owner_hb_ctx,
            ),
        )
        res_hb_nobind = ctx_no_insp_binding.call(
            "kanban_manual_heartbeat",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_VAL,
                "run_id": 1,
                "note": "alive without inspection binding",
            },
        )
        self.assertIs(res_hb_nobind["ok"], False)
        self.assertEqual(res_hb_nobind["code"], "unqualified_binding")

        self.assertEqual(self._capture_db_state(db_path), before)

    def test_03_validation_spoofing_wrong_owner_grant_run_and_state_unchanged(
        self,
    ) -> None:
        """Verify strict args, identity/inspection spoofing rejection, auth/run checks, zero DB mutation."""
        self._assert_activity_registered_before_new_api()

        import handoff
        import watchdog

        db_path = self._db_path("auth_spoofing.sqlite3")
        store = self._open_store(db_path)
        store.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_VAL,
            current_manual_run_id=1,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="claim-act-val",
            eligible_recipients=(SYN_RECIPIENT, SYN_OTHER),
            personas=(SYN_PERSONA,),
        )
        clock = handoff.SyntheticClock(1_700_110_000)
        svc = handoff.OfflineHandoffService(store, clock)

        owner_both = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_VAL,
            grants=frozenset({handoff.GRANT_PROGRESS_WRITE, handoff.GRANT_HEARTBEAT_WRITE}),
        )
        owner_prog_only = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_VAL,
            grants=frozenset({handoff.GRANT_PROGRESS_WRITE}),
        )
        owner_hb_only = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_VAL,
            grants=frozenset({handoff.GRANT_HEARTBEAT_WRITE}),
        )
        owner_handoff_only = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_VAL,
            grants=frozenset({handoff.GRANT_HANDOFF_SEND, handoff.GRANT_REMINDER_SCAN}),
        )
        other_both = self._make_principal(
            SYN_OTHER,
            task_id=SYN_TASK_VAL,
            grants=frozenset({handoff.GRANT_PROGRESS_WRITE, handoff.GRANT_HEARTBEAT_WRITE}),
        )
        persona_both = self._make_principal(
            SYN_PERSONA,
            task_id=SYN_TASK_VAL,
            grants=frozenset({handoff.GRANT_PROGRESS_WRITE, handoff.GRANT_HEARTBEAT_WRITE}),
        )

        # Issue a real owner inspection so wrong-owner / spoofing / stale-run checks exercise real gates.
        issued_owner_insp = svc.inspect_task_for_heartbeat(
            owner_both, summary="verified task state"
        )
        active_principal = [owner_both]
        active_inspection: list[object] = [issued_owner_insp]
        runtime = watchdog.OfflineH1Runtime(
            service=svc,
            principal_resolver=lambda: active_principal[0],
            inspection_resolver=lambda: active_inspection[0],
        )
        ctx = _SyntheticPluginContext()
        watchdog.register_h1_tools(ctx, offline_runtime=runtime)

        before = self._capture_db_state(db_path)

        base_prog = {
            "board": SYN_BOARD,
            "task_id": SYN_TASK_VAL,
            "run_id": 1,
            "evidence": "compiled offline artifact",
        }
        base_hb = {
            "board": SYN_BOARD,
            "task_id": SYN_TASK_VAL,
            "run_id": 1,
            "note": "checked active worker state",
        }

        # 1. Strict scope & required/unknown field rejection on both tools.
        for tool_name, base_args in (
            ("kanban_progress", base_prog),
            ("kanban_manual_heartbeat", base_hb),
        ):
            self.assertEqual(ctx.call(tool_name, ["not", "a", "mapping"])["code"], "validation_error")
            for bad_override in (
                {"board": "default"},
                {"board": "Bad Board!"},
                {"task_id": "invalid-task"},
                {"run_id": 0},
                {"run_id": -3},
                {"run_id": True},
                {"run_id": "1"},
            ):
                res = ctx.call(tool_name, dict(base_args, **bad_override))
                self.assertIs(res["ok"], False, f"{tool_name} accepted {bad_override!r}")
                self.assertEqual(res["code"], "validation_error")

            # Missing required payload key.
            payload_key = "evidence" if tool_name == "kanban_progress" else "note"
            missing_args = {k: v for k, v in base_args.items() if k != payload_key}
            res_missing = ctx.call(tool_name, missing_args)
            self.assertIs(res_missing["ok"], False)
            self.assertEqual(res_missing["code"], "validation_error")

            # Unknown extra key.
            res_extra = ctx.call(tool_name, dict(base_args, extra_field="nope"))
            self.assertIs(res_extra["ok"], False)
            self.assertEqual(res_extra["code"], "validation_error")

            # Identity, authority, and inspection spoofing fields rejected.
            for spoof_key, spoof_val in (
                ("actor_id", SYN_OWNER),
                ("principal_id", SYN_OWNER),
                ("owner_id", SYN_OWNER),
                ("grants", [handoff.GRANT_PROGRESS_WRITE, handoff.GRANT_HEARTBEAT_WRITE]),
                ("server_time", 1_700_110_000),
                ("inspection", {"summary": "forged"}),
                ("inspector_id", SYN_OWNER),
                ("inspected_at", 1_700_110_000),
                ("inspection_summary", "forged"),
                ("inspection_receipt", "forged"),
            ):
                bad_spoof = dict(base_args)
                bad_spoof[spoof_key] = spoof_val
                res_spoof = ctx.call(tool_name, bad_spoof)
                self.assertIs(res_spoof["ok"], False, f"{tool_name} accepted spoof {spoof_key}")
                self.assertEqual(res_spoof["code"], "identity_override")

            # Scope mismatch against trusted bound principal.
            for mismatch in (
                {"board": "board-syn-other"},
                {"task_id": SYN_TASK_HB},
                {"run_id": 2},
            ):
                res_mm = ctx.call(tool_name, dict(base_args, **mismatch))
                self.assertIs(res_mm["ok"], False)
                self.assertEqual(res_mm["code"], "scope_mismatch")

        # 2. Accepted evidence and note validation errors.
        for bad_evidence in (
            "",
            "   ",
            "https://example.com/report",
            "line1\nline2",
            123,
            True,
            None,
            {},
            {"k": ["nested-list"]},
        ):
            res_ev = ctx.call("kanban_progress", dict(base_prog, evidence=bad_evidence))
            self.assertIs(res_ev["ok"], False, f"Accepted invalid evidence {bad_evidence!r}")
            self.assertEqual(res_ev["code"], "validation_error")

        res_ev_spoof = ctx.call(
            "kanban_progress",
            dict(base_prog, evidence={"actor_id": SYN_OWNER, "step": "1"}),
        )
        self.assertIs(res_ev_spoof["ok"], False)
        self.assertEqual(res_ev_spoof["code"], "identity_override")

        for bad_note in (
            "",
            "   ",
            "http://example.com",
            "alive\nnewline",
            "a" * 257,
            42,
            None,
        ):
            res_note = ctx.call("kanban_manual_heartbeat", dict(base_hb, note=bad_note))
            self.assertIs(res_note["ok"], False, f"Accepted invalid note {bad_note!r}")
            self.assertEqual(res_note["code"], "validation_error")

        # 3. Wrong grants rejected.
        active_principal[0] = owner_hb_only
        res_prog_nogrant = ctx.call("kanban_progress", base_prog)
        self.assertIs(res_prog_nogrant["ok"], False)
        self.assertEqual(res_prog_nogrant["code"], "unauthorized")

        active_principal[0] = owner_prog_only
        res_hb_nogrant = ctx.call("kanban_manual_heartbeat", base_hb)
        self.assertIs(res_hb_nogrant["ok"], False)
        self.assertEqual(res_hb_nogrant["code"], "unauthorized")

        active_principal[0] = owner_handoff_only
        self.assertEqual(ctx.call("kanban_progress", base_prog)["code"], "unauthorized")
        self.assertEqual(ctx.call("kanban_manual_heartbeat", base_hb)["code"], "unauthorized")

        # 4. Wrong owner and registered persona rejected.
        active_principal[0] = other_both
        self.assertEqual(ctx.call("kanban_progress", base_prog)["code"], "unauthorized")
        self.assertEqual(ctx.call("kanban_manual_heartbeat", base_hb)["code"], "unauthorized")

        active_principal[0] = persona_both
        self.assertEqual(ctx.call("kanban_progress", base_prog)["code"], "validation_error")
        self.assertEqual(ctx.call("kanban_manual_heartbeat", base_hb)["code"], "validation_error")

        self.assertEqual(self._capture_db_state(db_path), before)

        # 5. Stale run rejected when task current_manual_run_id advances beyond bound run_id.
        store.set_current_manual_run(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_VAL,
            manual_run_id=2,
        )
        before_stale = self._capture_db_state(db_path)
        active_principal[0] = owner_both
        res_prog_stale = ctx.call("kanban_progress", base_prog)
        self.assertIs(res_prog_stale["ok"], False)
        self.assertEqual(res_prog_stale["code"], "stale_run")

        res_hb_stale = ctx.call("kanban_manual_heartbeat", base_hb)
        self.assertIs(res_hb_stale["ok"], False)
        self.assertEqual(res_hb_stale["code"], "stale_run")

        # Run 2 principal with run 1 inspection also fails closed as stale_run.
        active_principal[0] = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_VAL,
            manual_run_id=2,
            grants=frozenset({handoff.GRANT_HEARTBEAT_WRITE}),
        )
        res_hb_stale_insp = ctx.call(
            "kanban_manual_heartbeat", dict(base_hb, run_id=2)
        )
        self.assertIs(res_hb_stale_insp["ok"], False)
        self.assertEqual(res_hb_stale_insp["code"], "stale_run")

        self.assertEqual(self._capture_db_state(db_path), before_stale)

    def test_04_manual_heartbeat_inspection_gate_repeated_liveness_and_no_side_effects(
        self,
    ) -> None:
        """Verify absent/invalid/forged/stale inspection rejection vs issued inspection & repeated liveness."""
        self._assert_activity_registered_before_new_api()

        import handoff
        import watchdog

        db_path = self._db_path("heartbeat_inspection.sqlite3")
        store1 = self._open_store(db_path)
        store1.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_HB,
            current_manual_run_id=1,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="claim-act-hb-ttl",
            eligible_recipients=(SYN_RECIPIENT,),
            personas=(SYN_PERSONA,),
        )
        clock = handoff.SyntheticClock(1_700_120_000)

        class _InspectionSpyService(handoff.OfflineHandoffService):
            def __init__(self, store_arg, clock_arg) -> None:
                super().__init__(store_arg, clock_arg)
                self.inspect_call_count = 0

            def inspect_task_for_heartbeat(self, ctx, *, summary: str):
                self.inspect_call_count += 1
                return super().inspect_task_for_heartbeat(ctx, summary=summary)

        svc1 = _InspectionSpyService(store1, clock)
        owner_ctx = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_HB,
            grants=frozenset({handoff.GRANT_PROGRESS_WRITE, handoff.GRANT_HEARTBEAT_WRITE}),
        )
        active_inspection: list[object] = [None]
        runtime1 = watchdog.OfflineH1Runtime(
            service=svc1,
            principal_resolver=lambda: owner_ctx,
            inspection_resolver=lambda: active_inspection[0],
        )
        ctx1 = _SyntheticPluginContext()
        watchdog.register_h1_tools(ctx1, offline_runtime=runtime1)

        hb_args = {
            "board": SYN_BOARD,
            "task_id": SYN_TASK_HB,
            "run_id": 1,
            "note": "inspected live task and still running",
        }
        before = self._capture_db_state(db_path)

        # 1. Absent inspection fails closed; handler must never auto-inspect or infer from note.
        res_absent = ctx1.call("kanban_manual_heartbeat", hb_args)
        self.assertIs(res_absent["ok"], False)
        self.assertEqual(res_absent["code"], "validation_error")
        self.assertEqual(svc1.inspect_call_count, 0)

        # 2. Invalid non-SyntheticInspection object fails closed.
        active_inspection[0] = {"inspector_id": SYN_OWNER, "summary": "forged"}
        res_bad_type = ctx1.call("kanban_manual_heartbeat", hb_args)
        self.assertIs(res_bad_type["ok"], False)
        self.assertEqual(res_bad_type["code"], "validation_error")
        self.assertEqual(svc1.inspect_call_count, 0)

        # 3. Forged SyntheticInspection with matching fields fails closed.
        active_inspection[0] = handoff.SyntheticInspection(
            inspector_id=SYN_OWNER,
            scope=owner_ctx.scope,
            inspected_at=clock.now(),
            summary="forged inspection receipt",
            task_status="running",
            progress_seq=0,
        )
        res_forged = ctx1.call("kanban_manual_heartbeat", hb_args)
        self.assertIs(res_forged["ok"], False)
        self.assertEqual(res_forged["code"], "validation_error")
        self.assertEqual(svc1.inspect_call_count, 0)

        # 4. Inspection issued by a separate service instance fails closed.
        other_svc = handoff.OfflineHandoffService(store1, clock)
        active_inspection[0] = other_svc.inspect_task_for_heartbeat(
            owner_ctx, summary="issued by other service"
        )
        res_other_svc = ctx1.call("kanban_manual_heartbeat", hb_args)
        self.assertIs(res_other_svc["ok"], False)
        self.assertEqual(res_other_svc["code"], "validation_error")
        self.assertEqual(svc1.inspect_call_count, 0)
        self.assertEqual(self._capture_db_state(db_path), before)

        # 5. Independent prior service-issued inspection allows checked manual heartbeat.
        insp_t0 = clock.now()
        issued1 = svc1.inspect_task_for_heartbeat(
            owner_ctx, summary="checked card and active run"
        )
        self.assertEqual(svc1.inspect_call_count, 1)
        active_inspection[0] = issued1

        clock.advance(45)
        hb1_ts = clock.now()
        res_hb1 = ctx1.call("kanban_manual_heartbeat", hb_args)
        self.assertIs(res_hb1["ok"], True, res_hb1)
        self.assertEqual(svc1.inspect_call_count, 1, "Handler must not call inspect_task_for_heartbeat")
        self.assertEqual(res_hb1["board"], SYN_BOARD)
        self.assertEqual(res_hb1["task_id"], SYN_TASK_HB)
        self.assertEqual(res_hb1["run_id"], 1)
        self.assertEqual(res_hb1["ack"], {"acked": False})
        hb1 = res_hb1["heartbeat"]
        self.assertIs(hb1["recorded"], True)
        self.assertEqual(hb1["recorded_at"], hb1_ts)
        self.assertEqual(hb1["heartbeat_count"], 1)
        self.assertEqual(hb1["progress_seq"], 0)
        self.assertIsNone(hb1["last_progress_at"])
        self.assertIs(hb1["advances_progress"], False)
        self.assertIs(hb1["implies_ack"], False)
        self.assertIs(hb1["renews_ttl"], False)
        self.assertEqual(hb1["inspected_at"], insp_t0)

        # 6. Repeated liveness increments count & timestamp without advancing progress or mutating lifecycle.
        clock.advance(120)
        hb2_ts = clock.now()
        res_hb2 = ctx1.call(
            "kanban_manual_heartbeat",
            dict(hb_args, note="still working on long verification"),
        )
        self.assertIs(res_hb2["ok"], True, res_hb2)
        self.assertEqual(svc1.inspect_call_count, 1)
        hb2 = res_hb2["heartbeat"]
        self.assertIs(hb2["recorded"], True)
        self.assertEqual(hb2["recorded_at"], hb2_ts)
        self.assertEqual(hb2["heartbeat_count"], 2)
        self.assertEqual(hb2["progress_seq"], 0)
        self.assertIsNone(hb2["last_progress_at"])
        self.assertIs(hb2["advances_progress"], False)
        self.assertIs(hb2["implies_ack"], False)
        self.assertIs(hb2["renews_ttl"], False)

        snap_after_hb2 = store1.get_task_snapshot(
            board_id=SYN_BOARD, tenant_id=SYN_TENANT, task_id=SYN_TASK_HB
        )
        self.assertEqual(snap_after_hb2.owner_id, SYN_OWNER)
        self.assertEqual(snap_after_hb2.status, "running")
        self.assertEqual(snap_after_hb2.claim_token, "claim-act-hb-ttl")
        self.assertIsNone(snap_after_hb2.hold_reason)
        self.assertEqual(snap_after_hb2.progress_seq, 0)
        self.assertIsNone(snap_after_hb2.last_progress_at)
        self.assertEqual(snap_after_hb2.manual_heartbeat_count, 2)
        self.assertEqual(snap_after_hb2.last_manual_heartbeat_at, hb2_ts)

        # 7. Advancing progress makes prior inspection stale; heartbeat fails closed without mutation.
        clock.advance(60)
        prog_ts = clock.now()
        res_prog = ctx1.call(
            "kanban_progress",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_HB,
                "run_id": 1,
                "evidence": "milestone 1 verified",
            },
        )
        self.assertIs(res_prog["ok"], True, res_prog)
        self.assertEqual(res_prog["progress"]["progress_seq"], 1)
        after_prog_state = self._capture_db_state(db_path)

        clock.advance(30)
        res_stale_hb = ctx1.call("kanban_manual_heartbeat", hb_args)
        self.assertIs(res_stale_hb["ok"], False)
        self.assertEqual(res_stale_hb["code"], "validation_error")
        self.assertEqual(svc1.inspect_call_count, 1)
        self.assertEqual(self._capture_db_state(db_path), after_prog_state)

        # 8. Real close and reopen: old inspection rejected, fresh inspection succeeds.
        store1.close()
        store2 = self._open_store(db_path)
        svc2 = _InspectionSpyService(store2, clock)
        active_inspection2: list[object] = [issued1]
        runtime2 = watchdog.OfflineH1Runtime(
            service=svc2,
            principal_resolver=lambda: owner_ctx,
            inspection_resolver=lambda: active_inspection2[0],
        )
        ctx2 = _SyntheticPluginContext()
        watchdog.register_h1_tools(ctx2, offline_runtime=runtime2)

        res_reopen_old = ctx2.call("kanban_manual_heartbeat", hb_args)
        self.assertIs(res_reopen_old["ok"], False)
        self.assertEqual(res_reopen_old["code"], "validation_error")
        self.assertEqual(svc2.inspect_call_count, 0)

        insp_reopen_ts = clock.now()
        active_inspection2[0] = svc2.inspect_task_for_heartbeat(
            owner_ctx, summary="re-inspected after reopen"
        )
        clock.advance(15)
        res_hb3 = ctx2.call("kanban_manual_heartbeat", hb_args)
        self.assertIs(res_hb3["ok"], True, res_hb3)
        self.assertEqual(svc2.inspect_call_count, 1)
        self.assertEqual(res_hb3["heartbeat"]["heartbeat_count"], 3)
        self.assertEqual(res_hb3["heartbeat"]["progress_seq"], 1)
        self.assertEqual(res_hb3["heartbeat"]["last_progress_at"], prog_ts)
        self.assertEqual(res_hb3["heartbeat"]["inspected_at"], insp_reopen_ts)
        self.assertIs(res_hb3["heartbeat"]["advances_progress"], False)
        self.assertIs(res_hb3["heartbeat"]["implies_ack"], False)

        # Native heartbeat helper remains untouched and unregistered.
        native_check = handoff.preserve_native_heartbeat(
            handoff.NativeHeartbeat(source="native-syn", timestamp=clock.now(), token="hb-nat-1")
        )
        self.assertTrue(native_check.preserved)
        self.assertFalse(native_check.requires_registration)
        self.assertFalse(native_check.advances_progress)
        self.assertFalse(native_check.implies_ack)

    def test_05_novel_vs_replayed_evidence_through_reopen_and_pending_h1_unaffected(
        self,
    ) -> None:
        """Verify novel vs replayed evidence across SQLite reopen and pending H1 completely unaffected."""
        self._assert_activity_registered_before_new_api()

        import handoff
        import watchdog

        db_path = self._db_path("progress_reopen_h1.sqlite3")
        store1 = self._open_store(db_path)
        store1.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_PROG,
            current_manual_run_id=1,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="claim-act-prog",
            eligible_recipients=(SYN_RECIPIENT,),
            personas=(SYN_PERSONA,),
        )
        clock = handoff.SyntheticClock(1_700_130_000)
        svc1 = handoff.OfflineHandoffService(store1, clock)
        owner_ctx = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_PROG,
            grants=frozenset(
                {
                    handoff.GRANT_HANDOFF_SEND,
                    handoff.GRANT_REMINDER_SCAN,
                    handoff.GRANT_PROGRESS_WRITE,
                    handoff.GRANT_HEARTBEAT_WRITE,
                }
            ),
        )
        active_inspection: list[object] = [None]
        runtime1 = watchdog.OfflineH1Runtime(
            service=svc1,
            principal_resolver=lambda: owner_ctx,
            inspection_resolver=lambda: active_inspection[0],
        )
        ctx1 = _SyntheticPluginContext()
        watchdog.register_h1_tools(ctx1, offline_runtime=runtime1)

        # 1. Seed a pending unacknowledged H1 handoff at T0.
        created = ctx1.call(
            "kanban_handoff",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_PROG,
                "run_id": 1,
                "request_id": "req-act-pending-h1",
                "recipient": SYN_RECIPIENT,
                "report": "intermediate",
                "summary": "Awaiting recipient ACK while owner progresses",
                "completed": "Phase 1 done",
                "remaining": "Await ACK and finish phase 2",
                "next_action": "Review and ACK",
                "artifacts": ["docs/phase1.md"],
            },
        )
        self.assertIs(created["ok"], True, created)
        hid = created["persistence"]["handoff_id"]
        self.assertIs(created["ack"]["acked"], False)
        self.assertEqual(len(store1.list_attempts(hid)), 1)

        h1_before = self._capture_db_state(db_path)

        # 2. Novel string evidence advances progress_seq to 1.
        clock.advance(100)
        t_prog1 = clock.now()
        p1 = ctx1.call(
            "kanban_progress",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_PROG,
                "run_id": 1,
                "evidence": "ran offline test suite 1",
            },
        )
        self.assertIs(p1["ok"], True, p1)
        self.assertEqual(p1["board"], SYN_BOARD)
        self.assertEqual(p1["task_id"], SYN_TASK_PROG)
        self.assertEqual(p1["run_id"], 1)
        self.assertEqual(p1["ack"], {"acked": False})
        self.assertIs(p1["d2_free_text_eligibility_implied"], False)
        self.assertIs(p1["progress"]["advanced"], True)
        self.assertIs(p1["progress"]["duplicate"], False)
        self.assertEqual(p1["progress"]["progress_seq"], 1)
        self.assertEqual(p1["progress"]["last_progress_at"], t_prog1)
        digest1 = p1["progress"]["evidence_digest"]
        self.assertEqual(len(digest1), 64)

        # 3. Replayed identical string evidence does not advance progress.
        clock.advance(50)
        p1_dup = ctx1.call(
            "kanban_progress",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_PROG,
                "run_id": 1,
                "evidence": "ran offline test suite 1",
            },
        )
        self.assertIs(p1_dup["ok"], True, p1_dup)
        self.assertIs(p1_dup["progress"]["advanced"], False)
        self.assertIs(p1_dup["progress"]["duplicate"], True)
        self.assertEqual(p1_dup["progress"]["progress_seq"], 1)
        self.assertEqual(p1_dup["progress"]["last_progress_at"], t_prog1)
        self.assertEqual(p1_dup["progress"]["evidence_digest"], digest1)

        # 4. Novel mapping evidence advances progress_seq to 2; reordered keys replay as duplicate.
        clock.advance(50)
        t_prog2 = clock.now()
        p2 = ctx1.call(
            "kanban_progress",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_PROG,
                "run_id": 1,
                "evidence": {"step": "build", "passed": True, "count": 4},
            },
        )
        self.assertIs(p2["ok"], True, p2)
        self.assertIs(p2["progress"]["advanced"], True)
        self.assertIs(p2["progress"]["duplicate"], False)
        self.assertEqual(p2["progress"]["progress_seq"], 2)
        self.assertEqual(p2["progress"]["last_progress_at"], t_prog2)
        digest2 = p2["progress"]["evidence_digest"]
        self.assertNotEqual(digest2, digest1)

        clock.advance(50)
        p2_dup = ctx1.call(
            "kanban_progress",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_PROG,
                "run_id": 1,
                "evidence": {"count": 4, "passed": True, "step": "build"},
            },
        )
        self.assertIs(p2_dup["ok"], True, p2_dup)
        self.assertIs(p2_dup["progress"]["advanced"], False)
        self.assertIs(p2_dup["progress"]["duplicate"], True)
        self.assertEqual(p2_dup["progress"]["progress_seq"], 2)
        self.assertEqual(p2_dup["progress"]["last_progress_at"], t_prog2)
        self.assertEqual(p2_dup["progress"]["evidence_digest"], digest2)

        # 5. Inspected manual heartbeat alongside progress does not advance progress or ACK H1.
        active_inspection[0] = svc1.inspect_task_for_heartbeat(
            owner_ctx, summary="inspected at seq 2"
        )
        clock.advance(50)
        hb_res = ctx1.call(
            "kanban_manual_heartbeat",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_PROG,
                "run_id": 1,
                "note": "alive while awaiting handoff ack",
            },
        )
        self.assertIs(hb_res["ok"], True, hb_res)
        self.assertEqual(hb_res["heartbeat"]["heartbeat_count"], 1)
        self.assertEqual(hb_res["heartbeat"]["progress_seq"], 2)
        self.assertEqual(hb_res["heartbeat"]["last_progress_at"], t_prog2)

        # H1 tables (comments, handoff_events, sender_retry_attempts, sender_scan_state) unchanged.
        h1_after_act = self._capture_db_state(db_path)
        for protected_table in (
            "comments",
            "handoff_events",
            "sender_retry_attempts",
            "sender_scan_state",
            "task_principals",
        ):
            self.assertEqual(h1_after_act[protected_table], h1_before[protected_table])

        # 6. Real SQLite close & reopen: prior evidence still replays as duplicate; novel advances.
        store1.close()
        store2 = self._open_store(db_path)
        svc2 = handoff.OfflineHandoffService(store2, clock)
        runtime2 = watchdog.OfflineH1Runtime(
            service=svc2,
            principal_resolver=lambda: owner_ctx,
            inspection_resolver=lambda: None,
        )
        ctx2 = _SyntheticPluginContext()
        coordinator2 = watchdog.register_h1_tools(ctx2, offline_runtime=runtime2)

        clock.advance(100)
        p1_reopen_dup = ctx2.call(
            "kanban_progress",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_PROG,
                "run_id": 1,
                "evidence": "ran offline test suite 1",
            },
        )
        self.assertIs(p1_reopen_dup["ok"], True)
        self.assertIs(p1_reopen_dup["progress"]["advanced"], False)
        self.assertIs(p1_reopen_dup["progress"]["duplicate"], True)
        self.assertEqual(p1_reopen_dup["progress"]["progress_seq"], 2)
        self.assertEqual(p1_reopen_dup["progress"]["last_progress_at"], t_prog2)

        p2_reopen_dup = ctx2.call(
            "kanban_progress",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_PROG,
                "run_id": 1,
                "evidence": {"passed": True, "step": "build", "count": 4},
            },
        )
        self.assertIs(p2_reopen_dup["ok"], True)
        self.assertIs(p2_reopen_dup["progress"]["advanced"], False)
        self.assertIs(p2_reopen_dup["progress"]["duplicate"], True)
        self.assertEqual(p2_reopen_dup["progress"]["progress_seq"], 2)
        self.assertEqual(p2_reopen_dup["progress"]["last_progress_at"], t_prog2)

        clock.advance(100)
        t_prog3 = clock.now()
        p3 = ctx2.call(
            "kanban_progress",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_PROG,
                "run_id": 1,
                "evidence": "post-reopen verification step",
            },
        )
        self.assertIs(p3["ok"], True, p3)
        self.assertIs(p3["progress"]["advanced"], True)
        self.assertIs(p3["progress"]["duplicate"], False)
        self.assertEqual(p3["progress"]["progress_seq"], 3)
        self.assertEqual(p3["progress"]["last_progress_at"], t_prog3)

        # Protected lifecycle fields still intact.
        snap = store2.get_task_snapshot(
            board_id=SYN_BOARD, tenant_id=SYN_TENANT, task_id=SYN_TASK_PROG
        )
        self.assertEqual(snap.owner_id, SYN_OWNER)
        self.assertEqual(snap.status, "running")
        self.assertEqual(snap.claim_token, "claim-act-prog")
        self.assertIsNone(snap.hold_reason)
        self.assertEqual(snap.current_manual_run_id, 1)
        self.assertEqual(snap.progress_seq, 3)
        self.assertEqual(snap.last_progress_at, t_prog3)
        self.assertEqual(snap.manual_heartbeat_count, 1)

        # 7. Pending H1 handoff remains unacked and reminder scan still admits reminder #1 after 900s.
        replayed_h1 = svc2.get_handoff(owner_ctx, hid)
        self.assertIs(replayed_h1.acked, False)
        self.assertIsNone(replayed_h1.ack_receipt)

        clock.advance(600)  # total elapsed since T0 is 1100s >= 900s
        scan = coordinator2.scan_once()
        self.assertIs(scan["ok"], True, scan)
        self.assertIs(scan["scanned"], True)
        self.assertEqual(len(scan["admitted"]), 1)
        rem = scan["admitted"][0]
        self.assertEqual(rem["handoff_id"], hid)
        self.assertEqual(rem["attempt_number"], 2)
        self.assertEqual(rem["attempt_kind"], "reminder")
        self.assertEqual(rem["route_status"], "unavailable")
        self.assertEqual(rem["delivery_status"], "unavailable")
        self.assertIs(rem["delivered"], False)
        self.assertIs(rem["transient"], False)
        self.assertEqual(len(store2.list_attempts(hid)), 2)

    def test_06_progress_mapping_evidence_rejects_reserved_inspection_keys(
        self,
    ) -> None:
        """Reject reserved inspection keys in mapping evidence while preserving valid controls."""
        self._assert_activity_registered_before_new_api()

        import handoff
        import watchdog

        db_path = self._db_path("progress_reserved_inspection_keys.sqlite3")
        store = self._open_store(db_path)
        store.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_PROG,
            current_manual_run_id=1,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="claim-act-insp-keys",
            eligible_recipients=(SYN_RECIPIENT,),
            personas=(SYN_PERSONA,),
        )
        clock = handoff.SyntheticClock(1_700_140_000)
        svc = handoff.OfflineHandoffService(store, clock)
        owner_ctx = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_PROG,
            grants=frozenset({handoff.GRANT_PROGRESS_WRITE}),
        )
        runtime = watchdog.OfflineH1Runtime(
            service=svc,
            principal_resolver=lambda: owner_ctx,
        )
        ctx = _SyntheticPluginContext()
        watchdog.register_h1_tools(ctx, offline_runtime=runtime)

        base_prog = {
            "board": SYN_BOARD,
            "task_id": SYN_TASK_PROG,
            "run_id": 1,
        }

        # Retain valid mapping, reordered-key replay, valid text, and non-reserved key controls.
        t_valid_map = clock.now()
        p_valid = ctx.call(
            "kanban_progress",
            dict(base_prog, evidence={"step": "verify", "passed": True, "count": 2}),
        )
        self.assertIs(p_valid["ok"], True, p_valid)
        self.assertIs(p_valid["progress"]["advanced"], True)
        self.assertIs(p_valid["progress"]["duplicate"], False)
        self.assertEqual(p_valid["progress"]["progress_seq"], 1)
        self.assertEqual(p_valid["progress"]["last_progress_at"], t_valid_map)

        clock.advance(10)
        p_replay = ctx.call(
            "kanban_progress",
            dict(base_prog, evidence={"count": 2, "passed": True, "step": "verify"}),
        )
        self.assertIs(p_replay["ok"], True, p_replay)
        self.assertIs(p_replay["progress"]["advanced"], False)
        self.assertIs(p_replay["progress"]["duplicate"], True)
        self.assertEqual(p_replay["progress"]["progress_seq"], 1)
        self.assertEqual(p_replay["progress"]["last_progress_at"], t_valid_map)
        self.assertEqual(
            p_replay["progress"]["evidence_digest"],
            p_valid["progress"]["evidence_digest"],
        )

        clock.advance(10)
        p_text = ctx.call(
            "kanban_progress",
            dict(base_prog, evidence="checked inspection_receipt reference"),
        )
        self.assertIs(p_text["ok"], True, p_text)
        self.assertIs(p_text["progress"]["advanced"], True)
        self.assertEqual(p_text["progress"]["progress_seq"], 2)

        clock.advance(10)
        p_val_map = ctx.call(
            "kanban_progress",
            dict(base_prog, evidence={"note": "saw inspection_receipt in log"}),
        )
        self.assertIs(p_val_map["ok"], True, p_val_map)
        self.assertIs(p_val_map["progress"]["advanced"], True)
        self.assertEqual(p_val_map["progress"]["progress_seq"], 3)

        # Cover every existing reserved inspection key, standalone and mixed with valid fields.
        reserved_samples = (
            ("inspection_receipt", "claimed"),
            ("inspection", "verified"),
            ("inspection_id", "insp-syn-1"),
            ("inspector", SYN_OWNER),
            ("inspector_id", SYN_OWNER),
            ("inspected_at", clock.now()),
            ("inspection_summary", "claimed live check"),
        )
        self.assertEqual(
            {k for k, _ in reserved_samples},
            set(watchdog._FORBIDDEN_INSPECTION_KEYS),
            "Test must cover every reserved inspection key in watchdog._FORBIDDEN_INSPECTION_KEYS",
        )

        for key, val in reserved_samples:
            cases = (
                (f"solo:{key}", {key: val}),
                (f"mixed:{key}", {"step": "build", key: val, "passed": True, "count": 1}),
            )
            for label, bad_evidence in cases:
                with self.subTest(case=label):
                    before_case = self._capture_db_state(db_path)
                    res = ctx.call(
                        "kanban_progress",
                        dict(base_prog, evidence=bad_evidence),
                    )
                    self.assertIs(
                        res["ok"],
                        False,
                        f"kanban_progress accepted reserved inspection key ({label}): {res!r}",
                    )
                    self.assertEqual(res["code"], "identity_override")
                    self.assertEqual(self._capture_db_state(db_path), before_case)


if __name__ == "__main__":
    unittest.main()
