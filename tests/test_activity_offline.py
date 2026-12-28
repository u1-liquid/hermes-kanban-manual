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
            "sender_attempt_outcomes",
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

        # 3. Runtime with valid principal but NO inspection binding fails closed on heartbeat.
        owner_hb_ctx = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_VAL,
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
        )
        other_both = self._make_principal(
            SYN_OTHER,
            task_id=SYN_TASK_VAL,
        )
        persona_both = self._make_principal(
            SYN_PERSONA,
            task_id=SYN_TASK_VAL,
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
                ("grants", ["task:progress", "task:heartbeat"]),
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

        # 3. Wrong owner and registered persona rejected.
        active_principal[0] = other_both
        self.assertEqual(ctx.call("kanban_progress", base_prog)["code"], "unauthorized")
        self.assertEqual(ctx.call("kanban_manual_heartbeat", base_hb)["code"], "unauthorized")

        active_principal[0] = persona_both
        self.assertEqual(ctx.call("kanban_progress", base_prog)["code"], "validation_error")
        self.assertEqual(ctx.call("kanban_manual_heartbeat", base_hb)["code"], "validation_error")

        self.assertEqual(self._capture_db_state(db_path), before)

        # 4. Stale run rejected when task current_manual_run_id advances beyond bound run_id.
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

    def test_07_same_run_reassignment_clears_previous_owner_progress_timestamp(
        self,
    ) -> None:
        """Same-run reassignment via sync_task_state must clear previous owner's last_progress_at."""
        import card_predicate
        import handoff
        import watchdog

        db_path = self._db_path("same_run_reassignment.sqlite3")
        store = self._open_store(db_path)
        run_started = 1_700_200_000
        clock = handoff.SyntheticClock(run_started + 600)
        svc = handoff.OfflineHandoffService(store, clock)

        store.sync_task_state(
            SYN_BOARD,
            SYN_TENANT,
            SYN_TASK_PROG,
            1,
            SYN_OWNER,
            "running",
            "claim-owner-a",
            None,
        )
        owner_a_ctx = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_PROG,
        )
        prog_a = svc.record_progress(owner_a_ctx, evidence="owner A checkpoint 1")
        self.assertTrue(prog_a.advanced)
        self.assertEqual(prog_a.progress_seq, 1)
        self.assertEqual(prog_a.last_progress_at, run_started + 600)

        # Same-run reassignment from SYN_OWNER to SYN_OTHER without changing run_id.
        store.sync_task_state(
            SYN_BOARD,
            SYN_TENANT,
            SYN_TASK_PROG,
            1,
            SYN_OTHER,
            "running",
            f"manual:{SYN_OTHER}",
            None,
        )
        reassigned = store.get_task_snapshot(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_PROG,
        )
        self.assertEqual(reassigned.current_manual_run_id, 1)
        self.assertEqual(reassigned.owner_id, SYN_OTHER)
        self.assertEqual(reassigned.progress_seq, 1)
        self.assertIsNone(
            reassigned.last_progress_at,
            "Previous owner's last_progress_at must be cleared on same-run reassignment",
        )

        # Watchdog activity evaluation at run_started + 1000 (>= 900s after run start,
        # < 900s after A's progress at +600) must NOT credit A's progress timestamp to B.
        snap = card_predicate.CardSnapshot(
            board_identity=SYN_BOARD,
            tenant=SYN_TENANT,
            task=card_predicate.TaskRow(
                id=SYN_TASK_PROG,
                status="running",
                assignee=SYN_OTHER,
                tenant=SYN_TENANT,
                current_run_id=1,
                claim_lock=f"manual:{SYN_OTHER}",
            ),
            runs=(
                card_predicate.RunRow(
                    id=1,
                    task_id=SYN_TASK_PROG,
                    status="running",
                    profile=SYN_OTHER,
                    claim_lock=f"manual:{SYN_OTHER}",
                    started_at=run_started,
                ),
            ),
        )
        rt = watchdog.OfflineH1Runtime(
            service=svc,
            principal_resolver=lambda: None,
        )
        dec = watchdog.evaluate_card_with_activity(
            snap,
            now_ts=run_started + 1000,
            approved_scopes=(
                card_predicate.ApprovedBoardScope(
                    board_identity=SYN_BOARD,
                    tenant=SYN_TENANT,
                ),
            ),
            h1_runtimes=(rt,),
        )
        self.assertTrue(dec.eligible, f"Expected stale card for reassigned owner B, got {dec!r}")
        self.assertEqual(dec.reason, "eligible_stale")
        self.assertEqual(dec.anchor_ts, run_started)

    @contextlib.contextmanager
    def _load_host_modules(self, *, kanban_home_path: Path | None = None):
        """Load host_store, host_policy, host_driver offline with disposable stdlib stubs."""
        import importlib
        import sys
        import types

        import card_predicate
        import episode_ledger
        import handoff
        import watchdog

        pkg_name = "_kmw_offline_test_pkg"
        stub_names = (
            "hermes_constants",
            "hermes_cli",
            "hermes_cli.kanban_db",
            "hermes_cli.kanban_db_boards",
            "hermes_cli.kanban_db_dispatch",
            "hermes_cli.config",
            "hermes_cli.config_effective",
            "hermes_cli.plugin_isolation",
            "hermes_cli.plugins",
            "hermes_cli.profiles",
            "gateway",
            "gateway.session_context",
            "gateway.status",
            "agent",
            "agent.redact",
            "sqlite_support",
            pkg_name,
            f"{pkg_name}.card_predicate",
            f"{pkg_name}.episode_ledger",
            f"{pkg_name}.handoff",
            f"{pkg_name}.watchdog",
            f"{pkg_name}.host_store",
            f"{pkg_name}.host_board",
            f"{pkg_name}.host_policy",
            f"{pkg_name}.host_delivery",
            f"{pkg_name}.host_driver",
        )
        saved = {name: sys.modules.get(name) for name in stub_names}
        try:
            root_path = (
                Path(self._tmp.name) if kanban_home_path is None else kanban_home_path
            )

            hc_mod = types.ModuleType("hermes_constants")
            hc_mod.get_default_hermes_root = lambda: root_path
            hc_mod.PROFILE_ID_RE = re.compile(r"\A[a-z0-9][a-z0-9_-]{0,63}\Z")

            hcli_pkg = types.ModuleType("hermes_cli")
            hcli_pkg.__path__ = []
            kdb_mod = types.ModuleType("hermes_cli.kanban_db")
            kdb_mod.kanban_home = lambda: root_path
            kdbb_mod = types.ModuleType("hermes_cli.kanban_db_boards")
            kdbd_mod = types.ModuleType("hermes_cli.kanban_db_dispatch")
            cfg_mod = types.ModuleType("hermes_cli.config")
            cfg_mod.load_config_readonly = lambda: {
                "kanban": {"dispatch_in_gateway": False, "reconcile_orphans": False}
            }
            cfge_mod = types.ModuleType("hermes_cli.config_effective")

            class _RootConfigUnavailable(Exception):
                pass

            cfge_mod.RootConfigUnavailable = _RootConfigUnavailable
            cfge_mod.load_root_config = lambda: {}

            iso_mod = types.ModuleType("hermes_cli.plugin_isolation")
            iso_mod.isolation_mode = lambda: "in_process"

            plug_mod = types.ModuleType("hermes_cli.plugins")

            class _PluginHomeMoved(Exception):
                pass

            plug_mod.PluginHomeMoved = _PluginHomeMoved

            prof_mod = types.ModuleType("hermes_cli.profiles")
            prof_mod.normalize_profile_name = lambda name: str(name).strip().lower()
            prof_mod.profile_exists = lambda name: True

            gw_pkg = types.ModuleType("gateway")
            gw_pkg.__path__ = []
            gw_sess = types.ModuleType("gateway.session_context")
            gw_sess.get_session_env = lambda key, default="": default
            gw_stat = types.ModuleType("gateway.status")
            gw_stat.read_runtime_status = lambda: {"served_profiles": ["owner-a", "recip-b"]}

            ag_pkg = types.ModuleType("agent")
            ag_pkg.__path__ = []
            ag_red = types.ModuleType("agent.redact")

            sq_mod = types.ModuleType("sqlite_support")
            sq_mod.read_only_db_uri = lambda p: f"file:{p}?mode=ro"

            pkg_mod = types.ModuleType(pkg_name)
            pkg_mod.__path__ = [str(REPO_ROOT)]

            injected = {
                "hermes_constants": hc_mod,
                "hermes_cli": hcli_pkg,
                "hermes_cli.kanban_db": kdb_mod,
                "hermes_cli.kanban_db_boards": kdbb_mod,
                "hermes_cli.kanban_db_dispatch": kdbd_mod,
                "hermes_cli.config": cfg_mod,
                "hermes_cli.config_effective": cfge_mod,
                "hermes_cli.plugin_isolation": iso_mod,
                "hermes_cli.plugins": plug_mod,
                "hermes_cli.profiles": prof_mod,
                "gateway": gw_pkg,
                "gateway.session_context": gw_sess,
                "gateway.status": gw_stat,
                "agent": ag_pkg,
                "agent.redact": ag_red,
                "sqlite_support": sq_mod,
                pkg_name: pkg_mod,
                f"{pkg_name}.card_predicate": card_predicate,
                f"{pkg_name}.episode_ledger": episode_ledger,
                f"{pkg_name}.handoff": handoff,
                f"{pkg_name}.watchdog": watchdog,
            }
            sys.modules.update(injected)

            host_store = importlib.import_module(f"{pkg_name}.host_store")
            host_board = importlib.import_module(f"{pkg_name}.host_board")
            host_policy = importlib.import_module(f"{pkg_name}.host_policy")
            host_delivery = importlib.import_module(f"{pkg_name}.host_delivery")
            host_driver = importlib.import_module(f"{pkg_name}.host_driver")
            yield host_store, host_board, host_policy, host_delivery, host_driver
        finally:
            for name, orig in saved.items():
                if orig is None:
                    sys.modules.pop(name, None)
                else:
                    sys.modules[name] = orig

    def test_08_plain_text_progress_dedup_nfkc_casefold_whitespace_preserves_punctuation_words_and_map(
        self,
    ) -> None:
        """Plain text dedup uses NFKC, casefold, whitespace only; preserves punctuation, words, and map identity."""
        import handoff

        db_path = self._db_path("progress_text_dedup.sqlite3")
        store = self._open_store(db_path)
        clock = handoff.SyntheticClock(1_700_210_000)
        svc = handoff.OfflineHandoffService(store, clock)
        store.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_PROG,
            current_manual_run_id=1,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="claim-dedup",
        )
        owner_ctx = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_PROG,
        )

        # 1. Initial plain-text evidence.
        r1 = svc.record_progress(owner_ctx, evidence="Checked Build Step 1!")
        self.assertTrue(r1.advanced)
        self.assertFalse(r1.duplicate)
        self.assertEqual(r1.progress_seq, 1)

        # 2. NFKC + casefold + whitespace-only variants must dedup as duplicate.
        clock.advance(10)
        for variant in (
            "  checked   build   step 1!  ",
            "CHECKED BUILD STEP 1!",
            "Ｃｈｅｃｋｅｄ\u3000Build   Step 1!",
        ):
            with self.subTest(variant=variant):
                rv = svc.record_progress(owner_ctx, evidence=variant)
                self.assertFalse(rv.advanced, f"Variant {variant!r} must not advance")
                self.assertTrue(rv.duplicate, f"Variant {variant!r} must be duplicate")
                self.assertEqual(rv.progress_seq, 1)
                self.assertEqual(rv.evidence_digest, r1.evidence_digest)

        # 3. Punctuation difference must NOT be collapsed (counts as novel).
        clock.advance(10)
        r_punct = svc.record_progress(owner_ctx, evidence="Checked Build Step 1")
        self.assertTrue(r_punct.advanced)
        self.assertFalse(r_punct.duplicate)
        self.assertEqual(r_punct.progress_seq, 2)

        # 4. Changed word must count as novel.
        clock.advance(10)
        r_word = svc.record_progress(owner_ctx, evidence="Checked Build Step 2!")
        self.assertTrue(r_word.advanced)
        self.assertFalse(r_word.duplicate)
        self.assertEqual(r_word.progress_seq, 3)

        # 5. Structured mapping evidence preserves exact string values & structured identity.
        clock.advance(10)
        r_map1 = svc.record_progress(
            owner_ctx, evidence={"step": "Build  One", "count": 1}
        )
        self.assertTrue(r_map1.advanced)
        self.assertEqual(r_map1.progress_seq, 4)

        clock.advance(10)
        r_map_reordered = svc.record_progress(
            owner_ctx, evidence={"count": 1, "step": "Build  One"}
        )
        self.assertFalse(r_map_reordered.advanced)
        self.assertTrue(r_map_reordered.duplicate)
        self.assertEqual(r_map_reordered.progress_seq, 4)

        clock.advance(10)
        r_map_diff_case = svc.record_progress(
            owner_ctx, evidence={"step": "build one", "count": 1}
        )
        self.assertTrue(
            r_map_diff_case.advanced,
            "Structured mapping evidence must preserve exact string values",
        )
        self.assertEqual(r_map_diff_case.progress_seq, 5)

    def test_09_author_scoped_run_progress_dedup_allows_b_reuses_a_evidence_rejects_same_author_repeat(
        self,
    ) -> None:
        """Include author in run-scoped dedup so B can submit A's evidence while same-author repeat is duplicate."""
        import handoff

        db_path = self._db_path("author_scoped_dedup.sqlite3")
        store = self._open_store(db_path)
        clock = handoff.SyntheticClock(1_700_220_000)
        svc = handoff.OfflineHandoffService(store, clock)
        store.sync_task_state(
            SYN_BOARD,
            SYN_TENANT,
            SYN_TASK_PROG,
            1,
            SYN_OWNER,
            "running",
            "claim-a",
            None,
        )
        ctx_a = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_PROG,
        )
        ctx_b = self._make_principal(
            SYN_OTHER,
            task_id=SYN_TASK_PROG,
        )

        # Owner A submits evidence E, then repeats E -> duplicate.
        pa1 = svc.record_progress(ctx_a, evidence="verified artifact hash")
        self.assertTrue(pa1.advanced)
        self.assertEqual(pa1.progress_seq, 1)

        clock.advance(20)
        pa2 = svc.record_progress(ctx_a, evidence="  Verified   Artifact Hash ")
        self.assertFalse(pa2.advanced)
        self.assertTrue(pa2.duplicate)
        self.assertEqual(pa2.progress_seq, 1)

        # Same-run reassignment to Owner B.
        store.sync_task_state(
            SYN_BOARD,
            SYN_TENANT,
            SYN_TASK_PROG,
            1,
            SYN_OTHER,
            "running",
            "claim-b",
            None,
        )

        # Owner B submits the SAME evidence E in run 1 -> must advance!
        clock.advance(30)
        t_b = clock.now()
        pb1 = svc.record_progress(ctx_b, evidence="verified artifact hash")
        self.assertTrue(pb1.advanced, "Owner B must be allowed to submit A's evidence")
        self.assertFalse(pb1.duplicate)
        self.assertEqual(pb1.progress_seq, 2)
        self.assertEqual(pb1.last_progress_at, t_b)

        # Owner B repeating E in run 1 -> duplicate!
        clock.advance(20)
        pb2 = svc.record_progress(ctx_b, evidence="VERIFIED ARTIFACT HASH")
        self.assertFalse(pb2.advanced)
        self.assertTrue(pb2.duplicate)
        self.assertEqual(pb2.progress_seq, 2)
        self.assertEqual(pb2.last_progress_at, t_b)

        # Reassign back to A in same run 1 -> A repeating E is still duplicate for A!
        store.sync_task_state(
            SYN_BOARD,
            SYN_TENANT,
            SYN_TASK_PROG,
            1,
            SYN_OWNER,
            "running",
            "claim-a2",
            None,
        )
        clock.advance(20)
        pa3 = svc.record_progress(ctx_a, evidence="verified artifact hash")
        self.assertFalse(pa3.advanced)
        self.assertTrue(pa3.duplicate)
        self.assertEqual(pa3.progress_seq, 2)

    def test_10_stale_delayed_older_run_projection_preserves_newer_accepted_progress_after_reproject_replay(
        self,
    ) -> None:
        """Stale delayed older run projection must not erase newer accepted progress even after reproject/replay."""
        import card_predicate
        import handoff
        import watchdog

        db_path = self._db_path("stale_older_run_projection.sqlite3")
        store = self._open_store(db_path)
        run2_started = 1_700_230_000
        clock = handoff.SyntheticClock(run2_started + 500)
        svc = handoff.OfflineHandoffService(store, clock)

        # Task is already on run 2 with accepted progress and heartbeat.
        store.sync_task_state(
            SYN_BOARD,
            SYN_TENANT,
            SYN_TASK_PROG,
            2,
            SYN_OWNER,
            "running",
            "claim-r2",
            None,
        )
        ctx_r2 = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_PROG,
            manual_run_id=2,
        )
        prog_r2 = svc.record_progress(ctx_r2, evidence="run 2 accepted milestone")
        self.assertTrue(prog_r2.advanced)
        self.assertEqual(prog_r2.last_progress_at, run2_started + 500)

        insp = svc.inspect_task_for_heartbeat(ctx_r2, summary="run 2 check")
        clock.advance(30)
        hb_r2 = svc.record_manual_heartbeat(ctx_r2, inspection=insp, note="alive in run 2")
        self.assertEqual(hb_r2.heartbeat_count, 1)

        # Delayed stale older run 1 projection arrives.
        store.sync_task_state(
            SYN_BOARD,
            SYN_TENANT,
            SYN_TASK_PROG,
            1,
            SYN_OTHER,
            "running",
            "claim-r1",
            "hold",
        )
        snap_after_stale = store.get_task_snapshot(
            board_id=SYN_BOARD, tenant_id=SYN_TENANT, task_id=SYN_TASK_PROG
        )
        self.assertEqual(snap_after_stale.current_manual_run_id, 2)
        self.assertEqual(snap_after_stale.owner_id, SYN_OWNER)
        self.assertEqual(snap_after_stale.claim_token, "claim-r2")
        self.assertIsNone(snap_after_stale.hold_reason)
        self.assertEqual(snap_after_stale.progress_seq, 1)
        self.assertEqual(snap_after_stale.last_progress_at, run2_started + 500)
        self.assertEqual(snap_after_stale.manual_heartbeat_count, 1)

        # Subsequent reproject of run 2 + replay of run 2 progress still preserves accepted progress.
        store.sync_task_state(
            SYN_BOARD,
            SYN_TENANT,
            SYN_TASK_PROG,
            2,
            SYN_OWNER,
            "running",
            "claim-r2",
            None,
        )
        replay_dup = svc.record_progress(ctx_r2, evidence="run 2 accepted milestone")
        self.assertFalse(replay_dup.advanced)
        self.assertTrue(replay_dup.duplicate)
        self.assertEqual(replay_dup.last_progress_at, run2_started + 500)

        # Watchdog evaluation at run2_started + 1000 (< 900s since +500) still treats run 2 as healthy.
        snap_r2 = card_predicate.CardSnapshot(
            board_identity=SYN_BOARD,
            tenant=SYN_TENANT,
            task=card_predicate.TaskRow(
                id=SYN_TASK_PROG,
                status="running",
                assignee=SYN_OWNER,
                tenant=SYN_TENANT,
                current_run_id=2,
                claim_lock=f"manual:{SYN_OWNER}",
            ),
            runs=(
                card_predicate.RunRow(
                    id=2,
                    task_id=SYN_TASK_PROG,
                    status="running",
                    profile=SYN_OWNER,
                    claim_lock=f"manual:{SYN_OWNER}",
                    started_at=run2_started,
                ),
            ),
        )
        dec = watchdog.evaluate_card_with_activity(
            snap_r2,
            now_ts=run2_started + 1000,
            approved_scopes=(
                card_predicate.ApprovedBoardScope(
                    board_identity=SYN_BOARD, tenant=SYN_TENANT
                ),
            ),
            h1_runtimes=(
                watchdog.OfflineH1Runtime(service=svc, principal_resolver=lambda: None),
            ),
        )
        self.assertFalse(dec.eligible)
        self.assertEqual(dec.reason, "healthy_within_threshold")
        self.assertEqual(dec.anchor_ts, run2_started + 500)

    def test_11_lookup_activity_snapshot_reads_identical_store_once_and_fails_closed_on_conflicting_stores(
        self,
    ) -> None:
        """_lookup_activity_snapshot must read identical store object once and fail closed on distinct conflicting stores."""
        import card_predicate
        import handoff
        import watchdog

        class _CountingStore(handoff.SQLiteHandoffStore):
            def __init__(self, db_path: str) -> None:
                super().__init__(db_path)
                self.get_snapshot_calls = 0

            def get_task_snapshot(self, *, board_id: str, tenant_id: str, task_id: str):
                self.get_snapshot_calls += 1
                return super().get_task_snapshot(
                    board_id=board_id, tenant_id=tenant_id, task_id=task_id
                )

        store_a = _CountingStore(self._db_path("lookup_store_a.sqlite3"))
        self._stores.append(store_a)
        store_b = _CountingStore(self._db_path("lookup_store_b.sqlite3"))
        self._stores.append(store_b)

        store_a.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_PROG,
            current_manual_run_id=1,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="claim-1",
        )
        store_b.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_PROG,
            current_manual_run_id=1,
            owner_id=SYN_OTHER,  # distinct conflicting state!
            status="running",
            claim_token="claim-2",
        )

        clock = handoff.SyntheticClock(1_700_240_000)
        svc_a1 = handoff.OfflineHandoffService(store_a, clock)
        svc_a2 = handoff.OfflineHandoffService(store_a, clock)
        svc_b = handoff.OfflineHandoffService(store_b, clock)

        card_snap = card_predicate.CardSnapshot(
            board_identity=SYN_BOARD,
            tenant=SYN_TENANT,
            task=card_predicate.TaskRow(
                id=SYN_TASK_PROG,
                status="running",
                assignee=SYN_OWNER,
                tenant=SYN_TENANT,
                current_run_id=1,
                claim_lock="claim-1",
            ),
            runs=(
                card_predicate.RunRow(
                    id=1,
                    task_id=SYN_TASK_PROG,
                    status="running",
                    profile=SYN_OWNER,
                    claim_lock="claim-1",
                    started_at=1_700_238_000,
                ),
            ),
        )

        # 3 runtimes sharing the identical store_a object -> must read store_a ONCE!
        rts_same = (
            watchdog.OfflineH1Runtime(service=svc_a1, principal_resolver=lambda: None),
            watchdog.OfflineH1Runtime(service=svc_a1, principal_resolver=lambda: None),
            watchdog.OfflineH1Runtime(service=svc_a2, principal_resolver=lambda: None),
        )
        got, err = watchdog._lookup_activity_snapshot(card_snap, rts_same)
        self.assertIsNone(err)
        self.assertIsNotNone(got)
        assert got is not None
        self.assertEqual(got.owner_id, SYN_OWNER)
        self.assertEqual(
            store_a.get_snapshot_calls,
            1,
            f"Identical store object must be read once per lookup, got {store_a.get_snapshot_calls}",
        )

        # Distinct conflicting store objects (store_a vs store_b) -> must fail closed!
        store_a.get_snapshot_calls = 0
        store_b.get_snapshot_calls = 0
        rts_conflict = (
            watchdog.OfflineH1Runtime(service=svc_a1, principal_resolver=lambda: None),
            watchdog.OfflineH1Runtime(service=svc_a2, principal_resolver=lambda: None),
            watchdog.OfflineH1Runtime(service=svc_b, principal_resolver=lambda: None),
        )
        got_c, err_c = watchdog._lookup_activity_snapshot(card_snap, rts_conflict)
        self.assertIsNone(got_c)
        self.assertEqual(err_c, "ambiguous_activity_state")
        self.assertEqual(store_a.get_snapshot_calls, 1)
        self.assertEqual(store_b.get_snapshot_calls, 1)

    def test_12_scan_uses_fresh_reservation_time_after_slow_earlier_delivery_and_preserves_lease_fencing(
        self,
    ) -> None:
        """Second card after a slow earlier delivery must reserve with fresh_now and preserve lease fencing."""
        import card_predicate
        import episode_ledger
        import watchdog

        ledger_path = self._db_path("fresh_reserve_ledger.sqlite3")
        conn = sqlite3.connect(ledger_path)
        self.addCleanup(conn.close)
        ledger = episode_ledger.EpisodeLedger(conn, initialize=True)

        t0 = 1_700_250_000.0
        now_box = [t0]

        def _make_card(task_id: str) -> card_predicate.CardSnapshot:
            return card_predicate.CardSnapshot(
                board_identity=SYN_BOARD,
                tenant=SYN_TENANT,
                task=card_predicate.TaskRow(
                    id=task_id,
                    status="running",
                    assignee=SYN_OWNER,
                    tenant=SYN_TENANT,
                    current_run_id=1,
                    claim_lock=f"manual:{SYN_OWNER}",
                ),
                runs=(
                    card_predicate.RunRow(
                        id=1,
                        task_id=task_id,
                        status="running",
                        profile=SYN_OWNER,
                        claim_lock=f"manual:{SYN_OWNER}",
                        started_at=int(t0) - 2000,
                    ),
                ),
            )

        snap1 = _make_card("t_aa000001")
        snap2 = _make_card("t_aa000002")
        snaps_by_id = {"t_aa000001": snap1, "t_aa000002": snap2}

        def _deliver(req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
            if req.task_id == "t_aa000001":
                # Simulate a slow delivery exceeding the 60s pre-send pending lease!
                now_box[0] += 75.0
            return watchdog.DeliveryOutcome(
                status="accepted",
                receipt_id=f"rcpt-{req.task_id}",
                send_nonce=req.send_nonce,
                live_receipt=False,
            )

        scan_rt = watchdog.OfflineScanRuntime(
            ledger=ledger,
            shard_id=f"kmw:{SYN_BOARD}",
            scanner_id="scanner-1",
            approved_scopes=(
                card_predicate.ApprovedBoardScope(
                    board_identity=SYN_BOARD, tenant=SYN_TENANT
                ),
            ),
            clock=lambda: now_box[0],
            snapshot_provider=lambda: (snap1, snap2),
            snapshot_revalidator=lambda b, t, tid: snaps_by_id.get(tid),
            route_resolver=lambda exp, b, t, tid, rid: watchdog.VerifiedAssigneeRoute(
                assignee_id=exp,
                route_id="route-syn",
                channel="syn",
                authority_verified=True,
            ),
            delivery_sink=_deliver,
            dispatcher_guard=lambda: (True, "ok"),
        )
        coord = watchdog.H1Coordinator(scan_runtime=scan_rt)
        res = coord.scan_once(respect_cadence=False)
        self.assertIs(res["ok"], True, res)
        self.assertIs(res["scanned"], True)
        self.assertEqual(len(res["cards"]), 2)
        card1_rep, card2_rep = res["cards"]
        self.assertEqual(card1_rep["delivery_status"], "accepted")
        self.assertEqual(
            card2_rep["revalidation_status"],
            "ok",
            f"Card 2 must not hit pending_lease_expired after slow card 1 delivery: {card2_rep!r}",
        )
        self.assertEqual(card2_rep["delivery_status"], "accepted")

        # Lease fencing still fires when another scanner takes over before card 2.
        ledger_path2 = self._db_path("fresh_reserve_fence.sqlite3")
        conn2 = sqlite3.connect(ledger_path2)
        self.addCleanup(conn2.close)
        ledger2 = episode_ledger.EpisodeLedger(conn2, initialize=True)
        now_box2 = [t0]
        clock_calls2 = [0]
        takeover_done = [False]

        def _clock_with_takeover() -> float:
            clock_calls2[0] += 1
            # Calls 1..4 cover scan start + card 1 (fresh_now, now_reval, now_done).
            # Call 5 is card 2's fresh_now after card 1's outcome is committed.
            if clock_calls2[0] == 5 and not takeover_done[0]:
                takeover_done[0] = True
                now_box2[0] += 350.0
                rec = ledger2.reconcile_shard(f"kmw:{SYN_BOARD}", now_ts=now_box2[0])
                assert rec.quiesced
                acq2 = ledger2.acquire_scanner(
                    f"kmw:{SYN_BOARD}", "scanner-2", now_ts=now_box2[0]
                )
                assert acq2.acquired
            return now_box2[0]

        def _deliver_ok(req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
            return watchdog.DeliveryOutcome(
                status="accepted",
                receipt_id=f"rcpt-{req.task_id}",
                send_nonce=req.send_nonce,
                live_receipt=False,
            )

        scan_rt2 = watchdog.OfflineScanRuntime(
            ledger=ledger2,
            shard_id=f"kmw:{SYN_BOARD}",
            scanner_id="scanner-1",
            approved_scopes=(
                card_predicate.ApprovedBoardScope(
                    board_identity=SYN_BOARD, tenant=SYN_TENANT
                ),
            ),
            clock=_clock_with_takeover,
            snapshot_provider=lambda: (snap1, snap2),
            snapshot_revalidator=lambda b, t, tid: snaps_by_id.get(tid),
            route_resolver=lambda exp, b, t, tid, rid: watchdog.VerifiedAssigneeRoute(
                assignee_id=exp,
                route_id="route-syn",
                channel="syn",
                authority_verified=True,
            ),
            delivery_sink=_deliver_ok,
            dispatcher_guard=lambda: (True, "ok"),
        )
        coord2 = watchdog.H1Coordinator(scan_runtime=scan_rt2)
        res2 = coord2.scan_once(respect_cadence=False)
        self.assertIs(res2["ok"], False)
        self.assertEqual(res2["code"], "lease_lost")
        self.assertIn("t_aa000002", res2["deferred_task_ids"])

    def test_13_host_policy_activity_tools_gate_denies_false_or_omitted_keeps_h1_unaffected(
        self,
    ) -> None:
        """progress/heartbeat require activity_tools=True; false/omitted deny while H1 is unaffected."""
        import card_predicate
        import handoff
        import watchdog

        with self._load_host_modules() as (_hs, _hb, host_policy, _hd, _hdrv):
            class _FakeCtx:
                profile_name = "owner-a"

                def sdk_profiles(self):
                    return (("owner-a",), "owner-a")

                def process_role(self):
                    return "cli"

            scope = host_policy.PluginScope.capture_at_register(_FakeCtx())
            run_row = card_predicate.RunRow(
                id=1,
                task_id=SYN_TASK_PROG,
                status="running",
                profile="owner-a",
                claim_lock="claim-1",
                started_at=1_700_260_000,
            )
            snap = card_predicate.CardSnapshot(
                board_identity=SYN_BOARD,
                tenant=SYN_TENANT,
                task=card_predicate.TaskRow(
                    id=SYN_TASK_PROG,
                    status="running",
                    assignee="owner-a",
                    tenant=SYN_TENANT,
                    current_run_id=1,
                    claim_lock="claim-1",
                ),
                runs=(run_row,),
            )

            for label, board_entry, expect_activity in (
                (
                    "omitted",
                    {
                        "board": SYN_BOARD,
                        "tenant": SYN_TENANT,
                    },
                    False,
                ),
                (
                    "false",
                    {
                        "board": SYN_BOARD,
                        "tenant": SYN_TENANT,
                        "activity_tools": False,
                    },
                    False,
                ),
                (
                    "true",
                    {
                        "board": SYN_BOARD,
                        "tenant": SYN_TENANT,
                        "activity_tools": True,
                    },
                    True,
                ),
            ):
                with self.subTest(activity_tools=label):
                    pol_res = host_policy.validate_policy(
                        {"version": 2, "boards": [board_entry]},
                        owner="owner-a",
                    )
                    self.assertTrue(pol_res.ok, pol_res)
                    assert pol_res.policy is not None
                    pres = host_policy.resolve_principal_for(
                        scope,
                        pol_res.policy,
                        board=SYN_BOARD,
                        task_id=SYN_TASK_PROG,
                        run_id=1,
                        snapshot_revalidator=lambda b, t, tid: snap,
                    )
                    self.assertTrue(pres.ok, pres)
                    assert pres.principal is not None
                    self.assertFalse(hasattr(pres.principal, "grants"))

                    db_path = self._db_path(f"test13_act_{label}.sqlite3")
                    store = self._open_store(db_path)
                    store.seed_task(
                        board_id=SYN_BOARD,
                        tenant_id=SYN_TENANT,
                        task_id=SYN_TASK_PROG,
                        current_manual_run_id=1,
                        owner_id="owner-a",
                        status="running",
                        claim_token="claim-1",
                    )
                    svc = handoff.OfflineHandoffService(
                        store, handoff.SyntheticClock(1_700_260_100)
                    )
                    insp = svc.inspect_task_for_heartbeat(
                        pres.principal, summary=f"check {label}"
                    )
                    rt = host_policy.build_host_h1_runtime(
                        scope,
                        service=svc,
                        policy_loader=lambda _r=pol_res: _r,
                        snapshot_revalidator=lambda b, t, tid: snap,
                        inspection_resolver=lambda _i=insp: _i,
                    )
                    self.assertIsNotNone(rt)
                    assert rt is not None
                    reg = _SyntheticPluginContext()
                    watchdog.register_h1_tools(reg, offline_runtime=rt)

                    # Independent H1 send is always allowed for owner regardless of activity_tools.
                    res_h1 = reg.call(
                        "kanban_handoff",
                        {
                            "board": SYN_BOARD,
                            "task_id": SYN_TASK_PROG,
                            "run_id": 1,
                            "request_id": f"req-t13-{label}",
                            "recipient": "recip-b",
                            "report": "intermediate",
                            "summary": "H1 independent of activity_tools",
                            "completed": "a",
                            "remaining": "b",
                            "next_action": "ack",
                        },
                    )
                    self.assertIs(res_h1["ok"], True, res_h1)

                    res_hb = reg.call(
                        "kanban_manual_heartbeat",
                        {
                            "board": SYN_BOARD,
                            "task_id": SYN_TASK_PROG,
                            "run_id": 1,
                            "note": "alive",
                        },
                    )
                    res_prog = reg.call(
                        "kanban_progress",
                        {
                            "board": SYN_BOARD,
                            "task_id": SYN_TASK_PROG,
                            "run_id": 1,
                            "evidence": f"step {label}",
                        },
                    )
                    if expect_activity:
                        self.assertIs(res_hb["ok"], True, res_hb)
                        self.assertIs(res_prog["ok"], True, res_prog)
                    else:
                        self.assertIs(res_hb["ok"], False, res_hb)
                        self.assertEqual(res_hb["code"], "unauthorized", res_hb)
                        self.assertIs(res_prog["ok"], False, res_prog)
                        self.assertEqual(res_prog["code"], "unauthorized", res_prog)

    def test_14_host_driver_held_board_tenant_reload_refreshes_scan_scopes_preserves_ledger_dedup(
        self,
    ) -> None:
        """Reloading held board policy from t1->t2 must refresh scan scopes and preserve ledger/dedup."""
        import card_predicate
        import episode_ledger
        import handoff
        import watchdog

        with self._load_host_modules() as (host_store, host_board, host_policy, _hd, host_driver):
            class _FakeCtx:
                profile_name = "owner-a"

                def sdk_profiles(self):
                    return (("owner-a",), "owner-a")

                def process_role(self):
                    return "cli"

            scope = host_policy.PluginScope.capture_at_register(_FakeCtx())

            def _make_policy(tenant_name: str):
                res = host_policy.validate_policy(
                    {
                        "version": 2,
                        "boards": [
                            {
                                "board": SYN_BOARD,
                                "tenant": tenant_name,
                                "activity_tools": True,
                            }
                        ],
                    },
                    owner="owner-a",
                )
                assert res.ok and res.policy is not None
                return res.policy

            active_policy = [_make_policy("t1")]
            t0 = 1_700_270_000.0
            clock_box = [t0]

            ledger_conn = sqlite3.connect(self._db_path("held_reload_ledger.sqlite3"))
            self.addCleanup(ledger_conn.close)
            ledger = episode_ledger.EpisodeLedger(ledger_conn, initialize=True)
            activity_store = self._open_store(self._db_path("held_reload_activity.sqlite3"))

            class _FakeBoardStore:
                def __init__(self) -> None:
                    self.ledger = ledger
                    self.activity_store = activity_store
                    self._closed = False
                    self.status_writes: list[dict[str, object]] = []

                def check_board_identity(self) -> None:
                    return None

                def write_scan_status(self, extra: dict[str, object]) -> None:
                    self.status_writes.append(dict(extra))

                def close(self) -> None:
                    self._closed = True

            class _FakeLease:
                def __init__(self) -> None:
                    self.released = False

                def release(self) -> None:
                    self.released = True

            fake_store = _FakeBoardStore()
            fake_lease = _FakeLease()
            open_calls = [0]

            def _open_board_store(*args, **kwargs):
                open_calls[0] += 1
                return fake_store

            def _make_snap(task_id: str, tenant_name: str) -> card_predicate.CardSnapshot:
                return card_predicate.CardSnapshot(
                    board_identity=SYN_BOARD,
                    tenant=tenant_name,
                    task=card_predicate.TaskRow(
                        id=task_id,
                        status="running",
                        assignee="owner-a",
                        tenant=tenant_name,
                        current_run_id=1,
                        claim_lock="manual:owner-a",
                    ),
                    runs=(
                        card_predicate.RunRow(
                            id=1,
                            task_id=task_id,
                            status="running",
                            profile="owner-a",
                            claim_lock="manual:owner-a",
                            started_at=int(t0) - 2000,
                        ),
                    ),
                )

            snap_t1 = _make_snap("t_cc000001", "t1")
            snap_t2 = _make_snap("t_cc000002", "t2")
            snaps_by_key = {
                ("t1", "t_cc000001"): snap_t1,
                ("t2", "t_cc000002"): snap_t2,
            }
            delivered_tasks: list[str] = []

            def _deliver(req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
                delivered_tasks.append(req.task_id)
                return watchdog.DeliveryOutcome(
                    status="accepted",
                    receipt_id=f"rcpt-{req.task_id}",
                    send_nonce=req.send_nonce,
                    live_receipt=False,
                )

            class _FixedOrch:
                def resolve(self, slug: str):
                    return host_policy.OrchestratorResolution(
                        status="mapped",
                        profile="owner-a",
                        source="base",
                        reason="ok",
                    )

            engine = host_driver.HostDriverEngine(
                scope=scope,
                policy_loader=lambda: host_policy.PolicyLoadResult(
                    ok=True, policy=active_policy[0], code="ok", reason="ok"
                ),
                orchestrator_resolver=_FixedOrch(),
                clock=lambda: clock_box[0],
                list_boards=lambda names: (SYN_BOARD,),
                acquire_runner_lock=lambda slug, **kw: host_board.RunnerLockResult(
                    acquired=True, reason="ok", lease=fake_lease
                ),
                open_board_store=_open_board_store,
                snapshot_provider_factory=lambda slug: (lambda: (snap_t1, snap_t2)),
                snapshot_revalidator_factory=lambda slug: (
                    lambda b, t, tid: snaps_by_key.get((t, tid))
                ),
                dispatcher_guard=lambda: (True, "ok"),
                assignee_gate_builder=lambda: host_board.AssigneeGate(
                    predicate=lambda a: True, reason="ok"
                ),
                route_resolver=lambda exp, b, t, tid, rid: watchdog.VerifiedAssigneeRoute(
                    assignee_id=exp,
                    route_id="route-syn",
                    channel="syn",
                    authority_verified=True,
                ),
                delivery_sink=_deliver,
                served_profiles_reader=lambda: ("owner-a",),
                scope_checker=lambda sc: host_policy.ScopeCheckResult(
                    ok=True, reason="ok", owner="owner-a"
                ),
            )

            # Tick 1 under tenant t1: t1 card accepted, t2 card rejected as unapproved.
            tick1 = engine.run_boards()
            self.assertTrue(tick1["ok"], tick1)
            self.assertEqual(open_calls[0], 1)
            self.assertEqual(delivered_tasks, ["t_cc000001"], tick1)
            cards1 = {c["task_id"]: c for c in tick1["boards"][SYN_BOARD]["scan"]["cards"]}
            self.assertEqual(cards1["t_cc000001"]["delivery_status"], "accepted")
            self.assertEqual(cards1["t_cc000002"]["predicate_reason"], "unapproved_board_or_tenant")

            # Reload policy tenant t1 -> t2 while board stays held.
            active_policy[0] = _make_policy("t2")
            clock_box[0] += 10.0
            tick2 = engine.run_boards()
            self.assertTrue(tick2["ok"], tick2)
            # Store/lease preserved (not reopened or released).
            self.assertEqual(open_calls[0], 1)
            self.assertFalse(fake_lease.released)
            cards2 = {c["task_id"]: c for c in tick2["boards"][SYN_BOARD]["scan"]["cards"]}
            self.assertEqual(
                cards2["t_cc000001"]["predicate_reason"],
                "unapproved_board_or_tenant",
                f"Old tenant t1 card must be rejected after t1->t2 reload: {cards2['t_cc000001']!r}",
            )
            self.assertEqual(
                cards2["t_cc000002"]["delivery_status"],
                "accepted",
                f"New tenant t2 card must be accepted after t1->t2 reload: {cards2['t_cc000002']!r}",
            )
            self.assertEqual(delivered_tasks, ["t_cc000001", "t_cc000002"])

            # Reload back to t1 -> t1 episode dedup in ledger is preserved (no duplicate send!).
            active_policy[0] = _make_policy("t1")
            clock_box[0] += 10.0
            tick3 = engine.run_boards()
            self.assertTrue(tick3["ok"], tick3)
            cards3 = {c["task_id"]: c for c in tick3["boards"][SYN_BOARD]["scan"]["cards"]}
            self.assertEqual(cards3["t_cc000001"]["committed_ledger_state"], "accepted")
            self.assertEqual(cards3["t_cc000001"]["delivery_status"], "not_attempted")
            self.assertEqual(delivered_tasks, ["t_cc000001", "t_cc000002"])

    def test_15_host_driver_multi_tenant_board_resolves_by_trusted_card_tenant_incl_heartbeat_inspection(
        self,
    ) -> None:
        """Multiple policy entries on same board resolve via trusted card tenant incl heartbeat inspection, reject absent/mismatch."""
        import card_predicate
        import handoff
        import watchdog

        with self._load_host_modules() as (_hs, _hb, host_policy, _hd, host_driver):
            raw_policy = {
                "version": 2,
                "boards": [
                    {
                        "board": SYN_BOARD,
                        "tenant": "t1",
                        "activity_tools": True,
                    },
                    {
                        "board": SYN_BOARD,
                        "tenant": "t2",
                        "activity_tools": True,
                    },
                ],
            }

            class _FakeCtx:
                profile_name = "owner-a"

                def sdk_profiles(self):
                    return (("owner-a",), "owner-a")

                def process_role(self):
                    return "cli"

                def get_config(self, key: str):
                    if key == "policy":
                        return raw_policy
                    return None

            scope = host_policy.PluginScope.capture_at_register(_FakeCtx())
            act_store = self._open_store(self._db_path("multi_tenant_act.sqlite3"))
            clock_ts = 1_700_280_000
            board_svc = handoff.OfflineHandoffService(
                act_store, handoff.SyntheticClock(clock_ts)
            )

            class _FakeBoardStore:
                def __init__(self) -> None:
                    self.activity_store = act_store
                    self._closed = False

                def check_board_identity(self) -> None:
                    return None

                def close(self) -> None:
                    self._closed = True

            class _FakeHeld:
                def __init__(self) -> None:
                    self.board_store = _FakeBoardStore()
                    self.board_service = board_svc

            class _FakeEngine:
                def __init__(self) -> None:
                    self.stopped = False
                    self._held_boards = {SYN_BOARD: _FakeHeld()}

            def _snap(
                task_id: str,
                *,
                task_tenant: str | None,
                snap_tenant: str | None,
            ) -> card_predicate.CardSnapshot:
                return card_predicate.CardSnapshot(
                    board_identity=SYN_BOARD,
                    tenant=snap_tenant,
                    task=card_predicate.TaskRow(
                        id=task_id,
                        status="running",
                        assignee="owner-a",
                        tenant=task_tenant,
                        current_run_id=1,
                        claim_lock="manual:owner-a",
                    ),
                    runs=(
                        card_predicate.RunRow(
                            id=1,
                            task_id=task_id,
                            status="running",
                            profile="owner-a",
                            claim_lock="manual:owner-a",
                            started_at=clock_ts - 100,
                        ),
                    ),
                )

            snaps = {
                "t_aa000002": _snap("t_aa000002", task_tenant="t2", snap_tenant=None),
                "t_aa000003": _snap("t_aa000003", task_tenant="t3", snap_tenant="t3"),
                "t_aa000004": _snap("t_aa000004", task_tenant=None, snap_tenant=None),
                "t_aa000005": _snap("t_aa000005", task_tenant="t2", snap_tenant="t1"),
            }

            class _FakeDelivery:
                def __init__(self) -> None:
                    self.consumed_calls: list[tuple[str, str, str, int]] = []
                    self.slots: dict[tuple[str, str, str, int], handoff.SyntheticInspection] = {}

                def consume_heartbeat_inspection(
                    self, *, board: str, tenant: str, task_id: str, run_id: int
                ):
                    self.consumed_calls.append((board, tenant, task_id, run_id))
                    return self.slots.pop((board, tenant, task_id, run_id), None)

            delivery = _FakeDelivery()
            runtime = host_driver.build_host_tool_runtime(
                scope=scope,
                engine=_FakeEngine(),
                delivery=delivery,
                clock=lambda: clock_ts,
                snapshot_revalidator=lambda b, t, tid: snaps.get(tid),
            )
            self.assertIsNotNone(runtime)
            assert runtime is not None

            ctx = _SyntheticPluginContext()
            watchdog.register_h1_tools(ctx, offline_runtime=runtime)

            # 1. Trusted card tenant t2 succeeds for kanban_progress on multi-tenant board.
            res_p = ctx.call(
                "kanban_progress",
                {
                    "board": SYN_BOARD,
                    "task_id": "t_aa000002",
                    "run_id": 1,
                    "evidence": "multi-tenant progress step 1",
                },
            )
            self.assertIs(res_p["ok"], True, res_p)
            self.assertEqual(res_p["progress"]["progress_seq"], 1)

            # 2. Trusted card tenant t2 resolves heartbeat inspection slot with tenant="t2".
            hb_ctx = self._make_principal(
                "owner-a",
                board_id=SYN_BOARD,
                tenant_id="t2",
                task_id="t_aa000002",
            )
            delivery.slots[(SYN_BOARD, "t2", "t_aa000002", 1)] = (
                board_svc.inspect_task_for_heartbeat(hb_ctx, summary="checked t2 card")
            )
            res_hb = ctx.call(
                "kanban_manual_heartbeat",
                {
                    "board": SYN_BOARD,
                    "task_id": "t_aa000002",
                    "run_id": 1,
                    "note": "alive on t2",
                },
            )
            self.assertIs(res_hb["ok"], True, res_hb)
            self.assertEqual(delivery.consumed_calls, [(SYN_BOARD, "t2", "t_aa000002", 1)])

            # 3. Unapproved tenant t3 rejected.
            res_unapproved = ctx.call(
                "kanban_progress",
                {
                    "board": SYN_BOARD,
                    "task_id": "t_aa000003",
                    "run_id": 1,
                    "evidence": "should fail",
                },
            )
            self.assertIs(res_unapproved["ok"], False)
            self.assertEqual(res_unapproved["code"], "unqualified_binding")

            # 4. Absent (null) tenant rejected.
            res_absent = ctx.call(
                "kanban_progress",
                {
                    "board": SYN_BOARD,
                    "task_id": "t_aa000004",
                    "run_id": 1,
                    "evidence": "should fail",
                },
            )
            self.assertIs(res_absent["ok"], False)
            self.assertEqual(res_absent["code"], "tenant_required")

            # 5. Mismatched snapshot tenant vs task tenant rejected.
            res_mismatch = ctx.call(
                "kanban_progress",
                {
                    "board": SYN_BOARD,
                    "task_id": "t_aa000005",
                    "run_id": 1,
                    "evidence": "should fail",
                },
            )
            self.assertIs(res_mismatch["ok"], False)
            self.assertEqual(res_mismatch["code"], "unqualified_binding")

    def test_16_host_store_all_three_pristine_bootstraps_atomic_rollback_retry_and_refuse_malformed(
        self,
    ) -> None:
        """All three pristine bootstraps must be atomic (metadata + DDL); fault rolls back, retry succeeds, malformed refused."""
        import episode_ledger
        import handoff

        with self._load_host_modules() as (host_store, _hb, _hp, _hd, _hdrv):
            ident = host_store.BoardIdentity(
                slug=SYN_BOARD,
                board_dir=Path(self._tmp.name),
                board_created_at=1_700_290_000,
                board_dev=1,
                board_ino=1,
            )

            # 1. Ledger pristine bootstrap fault mid-DDL rolls back completely; retry succeeds.
            ledger_db = Path(self._tmp.name) / "atomic_ledger.db"
            ledger_conn = sqlite3.connect(str(ledger_db))
            self.addCleanup(ledger_conn.close)

            def _deny_episodes(action, arg1, arg2, dbname, source):
                if action == sqlite3.SQLITE_CREATE_TABLE and arg1 == "episodes":
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK

            ledger_conn.set_authorizer(_deny_episodes)
            with self.assertRaises(host_store.HostStorageError):
                host_store._bootstrap_or_verify_ledger(ledger_conn, ident)
            ledger_conn.set_authorizer(None)
            self.assertEqual(
                host_store._user_tables(ledger_conn),
                set(),
                "Failed pristine ledger bootstrap must roll back kmw_board_meta and partial DDL",
            )
            led = host_store._bootstrap_or_verify_ledger(ledger_conn, ident)
            self.assertIsInstance(led, episode_ledger.EpisodeLedger)
            self.assertTrue(
                host_store._LEDGER_REQUIRED_TABLES.issubset(
                    host_store._user_tables(ledger_conn)
                )
            )

            # Malformed existing ledger (only kmw_board_meta) is still refused.
            bad_ledger_conn = sqlite3.connect(self._db_path("malformed_ledger.db"))
            self.addCleanup(bad_ledger_conn.close)
            bad_ledger_conn.execute(
                "CREATE TABLE kmw_board_meta (singleton_id INTEGER PRIMARY KEY, schema_version INTEGER, slug TEXT, board_created_at INTEGER)"
            )
            bad_ledger_conn.commit()
            with self.assertRaises(host_store.HostStorageError) as ctx_bad_l:
                host_store._bootstrap_or_verify_ledger(bad_ledger_conn, ident)
            self.assertEqual(ctx_bad_l.exception.code, "ledger_schema_mismatch")

            # 2. Activity pristine bootstrap fault mid-DDL rolls back completely; retry succeeds.
            act_db = Path(self._tmp.name) / "atomic_activity.db"
            act_db.touch(mode=0o600)
            st_act = act_db.stat()
            act_ident = (st_act.st_dev, st_act.st_ino)
            orig_create = getattr(handoff, "_create_schema_in_cursor", None)
            orig_store_cls = handoff.SQLiteHandoffStore

            if orig_create is not None:
                def _fail_activity_ddl(cur):
                    cur.execute("CREATE TABLE _partial_should_rollback (id INTEGER)")
                    raise sqlite3.OperationalError("injected activity DDL failure")

                handoff._create_schema_in_cursor = _fail_activity_ddl
            else:
                def _fail_open_store(*args, **kwargs):
                    raise sqlite3.OperationalError("injected activity store open failure")

                handoff.SQLiteHandoffStore = _fail_open_store
            try:
                with self.assertRaises(host_store.HostStorageError):
                    host_store._bootstrap_or_verify_activity(act_db, act_ident)
            finally:
                if orig_create is not None:
                    handoff._create_schema_in_cursor = orig_create
                else:
                    handoff.SQLiteHandoffStore = orig_store_cls

            with contextlib.closing(sqlite3.connect(str(act_db))) as chk:
                self.assertEqual(
                    host_store._user_tables(chk),
                    set(),
                    "Failed pristine activity bootstrap must roll back kmw_activity_meta and partial DDL",
                )
            act_store, _rb = host_store._bootstrap_or_verify_activity(act_db, act_ident)
            self._stores.append(act_store)
            self.assertTrue(
                host_store._ACTIVITY_REQUIRED_TABLES.issubset(
                    host_store._user_tables(act_store._conn)
                )
            )

            # Malformed existing activity DB (only kmw_activity_meta) is still refused.
            bad_act_db = Path(self._tmp.name) / "malformed_activity.db"
            with contextlib.closing(sqlite3.connect(str(bad_act_db))) as bc:
                bc.execute(
                    "CREATE TABLE kmw_activity_meta (singleton_id INTEGER PRIMARY KEY, schema_version INTEGER)"
                )
                bc.commit()
            st_bad_act = bad_act_db.stat()
            with self.assertRaises(host_store.HostStorageError) as ctx_bad_a:
                host_store._bootstrap_or_verify_activity(
                    bad_act_db, (st_bad_act.st_dev, st_bad_act.st_ino)
                )
            self.assertEqual(ctx_bad_a.exception.code, "activity_schema_mismatch")

            # 3. Receiver pristine bootstrap fault mid-DDL rolls back completely; retry succeeds.
            rec_db = Path(self._tmp.name) / "atomic_receiver.db"
            rec_conn = sqlite3.connect(str(rec_db))
            self.addCleanup(rec_conn.close)

            def _deny_seen_checks(action, arg1, arg2, dbname, source):
                if action == sqlite3.SQLITE_CREATE_TABLE and arg1 == "seen_checks":
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK

            rec_conn.set_authorizer(_deny_seen_checks)
            with self.assertRaises(host_store.HostStorageError):
                host_store._bootstrap_or_verify_receiver(rec_conn)
            rec_conn.set_authorizer(None)
            self.assertEqual(
                host_store._user_tables(rec_conn),
                set(),
                "Failed pristine receiver bootstrap must roll back kmw_receiver_meta on seen_checks fault",
            )
            host_store._bootstrap_or_verify_receiver(rec_conn)
            self.assertTrue(
                host_store._RECEIVER_REQUIRED_TABLES.issubset(
                    host_store._user_tables(rec_conn)
                )
            )

            # Malformed existing receiver DB (only kmw_receiver_meta) is still refused.
            bad_rec_conn = sqlite3.connect(self._db_path("malformed_receiver.db"))
            self.addCleanup(bad_rec_conn.close)
            bad_rec_conn.execute(
                "CREATE TABLE kmw_receiver_meta (singleton_id INTEGER PRIMARY KEY, schema_version INTEGER)"
            )
            bad_rec_conn.commit()
            with self.assertRaises(host_store.HostStorageError) as ctx_bad_r:
                host_store._bootstrap_or_verify_receiver(bad_rec_conn)
            self.assertEqual(ctx_bad_r.exception.code, "receiver_schema_mismatch")

    def test_17_interrupted_h1_in_flight_attempt_fails_closed_without_blind_retry(
        self,
    ) -> None:
        """Interrupted H1 admitted attempt after crash/outcome-write failure must never blind-retry."""
        import handoff

        db_path = self._db_path("interrupted_h1_in_flight.sqlite3")
        store = self._open_store(db_path)
        clock = handoff.SyntheticClock(1_700_300_000)
        svc = handoff.OfflineHandoffService(store, clock)
        store.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_PROG,
            current_manual_run_id=1,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="claim-h1-int",
            eligible_recipients=(SYN_RECIPIENT,),
        )
        owner_ctx = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_PROG,
        )
        created = svc.create_handoff(
            owner_ctx,
            {
                "request_id": "req-int-1",
                "recipient_id": SYN_RECIPIENT,
                "report_kind": "intermediate",
                "summary": "Awaiting ACK",
                "completed": "step 1",
                "remaining": "step 2",
                "next_action": "ack",
            },
        )
        hid = created.handoff_id
        # Simulate crash / outcome-write failure: attempt #1 remains in_flight.
        attempts_before = store.list_attempts(hid)
        self.assertEqual(len(attempts_before), 1)
        self.assertEqual(attempts_before[0].status, "in_flight")

        # After cooldown elapses, scan_reminders must fail closed with reason='in_flight' (no blind retry).
        clock.advance(handoff.REMINDER_COOLDOWN_SECONDS + 10)
        scan = svc.scan_reminders(owner_ctx)
        self.assertTrue(scan.scanned)
        self.assertEqual(scan.admitted, ())
        self.assertEqual(scan.decisions[hid].reason, "in_flight")
        self.assertEqual(len(store.list_attempts(hid)), 1)

    def test_w2_01_registered_paths_block_tenant_switch_and_activity_tools_revocation_preserve_controls(
        self,
    ) -> None:
        """Registered host tool paths must enforce same trusted tenant/run/operation and current permission."""
        import card_predicate
        import handoff
        import watchdog

        with self._load_host_modules() as (_hs, _hb, host_policy, _hd, host_driver):
            clock_ts = 1_700_310_000

            def _make_policy(
                *,
                t1_activity: bool = True,
                t2_activity: bool = False,
            ) -> dict[str, object]:
                return {
                    "version": 2,
                    "boards": [
                        {
                            "board": SYN_BOARD,
                            "tenant": "t1",
                            "activity_tools": t1_activity,
                        },
                        {
                            "board": SYN_BOARD,
                            "tenant": "t2",
                            "activity_tools": t2_activity,
                        },
                    ],
                }

            class _FakeCtx:
                def __init__(self, profile: str, policy_fn) -> None:
                    self.profile_name = profile
                    self._policy_fn = policy_fn

                def sdk_profiles(self):
                    return ((self.profile_name,), self.profile_name)

                def process_role(self):
                    return "cli"

                def get_config(self, key: str):
                    if key == "policy":
                        return self._policy_fn()
                    return None

            class _FakeBoardStore:
                def __init__(self, store_obj: handoff.SQLiteHandoffStore, *, owned: bool) -> None:
                    self.activity_store = store_obj
                    self._owned = owned
                    self._closed = False

                def check_board_identity(self) -> None:
                    return None

                def close(self) -> None:
                    self._closed = True
                    if self._owned:
                        self.activity_store.close()

            class _FakeHeld:
                def __init__(self, store_obj: handoff.SQLiteHandoffStore, svc_obj) -> None:
                    self.board_store = _FakeBoardStore(store_obj, owned=False)
                    self.board_service = svc_obj

            class _FakeEngine:
                def __init__(self, held: dict[str, object]) -> None:
                    self.stopped = False
                    self._held_boards = held

            class _FakeDelivery:
                def __init__(self) -> None:
                    self.consumed_calls: list[tuple[str, str, str, int]] = []
                    self.slots: dict[tuple[str, str, str, int], handoff.SyntheticInspection] = {}

                def consume_heartbeat_inspection(
                    self, *, board: str, tenant: str, task_id: str, run_id: int
                ):
                    self.consumed_calls.append((board, tenant, task_id, run_id))
                    return self.slots.pop((board, tenant, task_id, run_id), None)

            def _make_snap(
                task_id: str,
                *,
                tenant: str,
                assignee: str = "owner-a",
                run_id: int = 1,
            ) -> card_predicate.CardSnapshot:
                return card_predicate.CardSnapshot(
                    board_identity=SYN_BOARD,
                    tenant=tenant,
                    task=card_predicate.TaskRow(
                        id=task_id,
                        status="running",
                        assignee=assignee,
                        tenant=tenant,
                        current_run_id=run_id,
                        claim_lock=f"manual:{assignee}",
                    ),
                    runs=(
                        card_predicate.RunRow(
                            id=run_id,
                            task_id=task_id,
                            status="running",
                            profile=assignee,
                            claim_lock=f"manual:{assignee}",
                            started_at=clock_ts - 100,
                        ),
                    ),
                )

            def _build_registered(
                *,
                profile: str,
                policy_fn,
                revalidator,
                db_path: str,
                held: bool,
                held_store: handoff.SQLiteHandoffStore | None = None,
                held_svc: handoff.OfflineHandoffService | None = None,
                delivery: _FakeDelivery | None = None,
            ) -> _SyntheticPluginContext:
                scope = host_policy.PluginScope.capture_at_register(
                    _FakeCtx(profile, policy_fn)
                )
                engine = (
                    _FakeEngine({SYN_BOARD: _FakeHeld(held_store, held_svc)})
                    if held
                    else None
                )

                def _open_store(slug: str, **_kw):
                    self.assertEqual(slug, SYN_BOARD)
                    return _FakeBoardStore(handoff.SQLiteHandoffStore(db_path), owned=True)

                runtime = host_driver.build_host_tool_runtime(
                    scope=scope,
                    engine=engine,
                    delivery=delivery,
                    clock=lambda: clock_ts,
                    open_board_store=_open_store,
                    snapshot_revalidator=revalidator,
                )
                self.assertIsNotNone(runtime)
                assert runtime is not None
                reg = _SyntheticPluginContext()
                watchdog.register_h1_tools(reg, offline_runtime=runtime)
                return reg

            # 1. Genuine positives, differing tenant permissions, held & unheld H1 send/ACK controls.
            for mode in ("held", "unheld"):
                with self.subTest(controls_mode=mode):
                    db_path = self._db_path(f"w2_controls_{mode}.sqlite3")
                    store = self._open_store(db_path)
                    svc = handoff.OfflineHandoffService(
                        store, handoff.SyntheticClock(clock_ts)
                    )
                    snaps = {
                        "t_aa100001": _make_snap("t_aa100001", tenant="t1"),
                        "t_aa100002": _make_snap("t_aa100002", tenant="t2"),
                    }
                    delivery = _FakeDelivery()
                    pol_fn = lambda: _make_policy(t1_activity=True, t2_activity=False)
                    is_held = mode == "held"

                    owner_ctx = _build_registered(
                        profile="owner-a",
                        policy_fn=pol_fn,
                        revalidator=lambda b, t, tid: snaps.get(tid),
                        db_path=db_path,
                        held=is_held,
                        held_store=store,
                        held_svc=svc,
                        delivery=delivery,
                    )
                    recip_b_ctx = _build_registered(
                        profile="recip-b",
                        policy_fn=pol_fn,
                        revalidator=lambda b, t, tid: snaps.get(tid),
                        db_path=db_path,
                        held=is_held,
                        held_store=store,
                        held_svc=svc,
                    )
                    recip_a_ctx = _build_registered(
                        profile="recip-a",
                        policy_fn=pol_fn,
                        revalidator=lambda b, t, tid: snaps.get(tid),
                        db_path=db_path,
                        held=is_held,
                        held_store=store,
                        held_svc=svc,
                    )

                    # Genuine positive on t1 (activity_tools=True): progress + heartbeat succeed.
                    res_p1 = owner_ctx.call(
                        "kanban_progress",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_aa100001",
                            "run_id": 1,
                            "evidence": "t1 genuine progress",
                        },
                    )
                    self.assertIs(res_p1["ok"], True, res_p1)
                    self.assertEqual(res_p1["progress"]["progress_seq"], 1)

                    if is_held:
                        hb_p = self._make_principal(
                            "owner-a",
                            board_id=SYN_BOARD,
                            tenant_id="t1",
                            task_id="t_aa100001",
                        )
                        delivery.slots[(SYN_BOARD, "t1", "t_aa100001", 1)] = (
                            svc.inspect_task_for_heartbeat(hb_p, summary="t1 check")
                        )
                        res_hb1 = owner_ctx.call(
                            "kanban_manual_heartbeat",
                            {
                                "board": SYN_BOARD,
                                "task_id": "t_aa100001",
                                "run_id": 1,
                                "note": "alive on t1",
                            },
                        )
                        self.assertIs(res_hb1["ok"], True, res_hb1)
                        self.assertEqual(
                            delivery.consumed_calls,
                            [(SYN_BOARD, "t1", "t_aa100001", 1)],
                        )

                    # Differing tenant permissions: t2 has activity_tools=False -> progress/hb denied.
                    before_t2_deny = self._capture_db_state(db_path)
                    res_p2 = owner_ctx.call(
                        "kanban_progress",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_aa100002",
                            "run_id": 1,
                            "evidence": "t2 denied progress",
                        },
                    )
                    self.assertIs(res_p2["ok"], False, res_p2)
                    self.assertEqual(res_p2["code"], "unauthorized")
                    self.assertEqual(self._capture_db_state(db_path), before_t2_deny)

                    # H1 send & recipient ACK on t2 (activity_tools=False) succeed on held & unheld.
                    res_h1 = owner_ctx.call(
                        "kanban_handoff",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_aa100002",
                            "run_id": 1,
                            "request_id": f"req-{mode}-t2",
                            "recipient": "recip-b",
                            "report": "intermediate",
                            "summary": "H1 send with activity_tools=False",
                            "completed": "step 1",
                            "remaining": "step 2",
                            "next_action": "ack",
                        },
                    )
                    self.assertIs(res_h1["ok"], True, res_h1)
                    hid_t2 = res_h1["persistence"]["handoff_id"]

                    # Wrong recipient recip-a denied on t2; designated recipient recip-b succeeds.
                    res_ack_wrong = recip_a_ctx.call(
                        "kanban_ack",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_aa100002",
                            "run_id": 1,
                            "handoff_id": hid_t2,
                        },
                    )
                    self.assertIs(res_ack_wrong["ok"], False, res_ack_wrong)
                    self.assertEqual(res_ack_wrong["code"], "recipient_mismatch", res_ack_wrong)

                    res_ack_ok = recip_b_ctx.call(
                        "kanban_ack",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_aa100002",
                            "run_id": 1,
                            "handoff_id": hid_t2,
                        },
                    )
                    self.assertIs(res_ack_ok["ok"], True, res_ack_ok)
                    self.assertIs(res_ack_ok["ack"]["acked"], True)
                    self.assertEqual(res_ack_ok["ack"]["acked_by"], "recip-b")

            # 2. Tenant switch t1 -> t2 between auth (Read #1) and service resolution (Read #2) on progress (held & unheld).
            for mode in ("held", "unheld"):
                with self.subTest(tenant_switch_progress_mode=mode):
                    db_path = self._db_path(f"w2_switch_prog_{mode}.sqlite3")
                    store = self._open_store(db_path)
                    svc = handoff.OfflineHandoffService(
                        store, handoff.SyntheticClock(clock_ts)
                    )
                    # Seed t1 so a stale bound context could wrongly write to t1 if not blocked!
                    store.sync_task_state(
                        SYN_BOARD, "t1", "t_bb100001", 1, "owner-a", "running", "manual:owner-a", None
                    )
                    before = self._capture_db_state(db_path)

                    seq = [
                        _make_snap("t_bb100001", tenant="t1"),
                        _make_snap("t_bb100001", tenant="t2"),
                    ]
                    idx = [0]

                    def _switch_reval(b, t, tid, _seq=seq, _idx=idx):
                        snap = _seq[min(_idx[0], len(_seq) - 1)]
                        _idx[0] += 1
                        return snap

                    owner_ctx = _build_registered(
                        profile="owner-a",
                        policy_fn=lambda: _make_policy(t1_activity=True, t2_activity=False),
                        revalidator=_switch_reval,
                        db_path=db_path,
                        held=(mode == "held"),
                        held_store=store,
                        held_svc=svc,
                    )
                    res = owner_ctx.call(
                        "kanban_progress",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_bb100001",
                            "run_id": 1,
                            "evidence": "must not write on t1->t2 switch",
                        },
                    )
                    self.assertIs(res["ok"], False, f"Expected refusal on t1->t2 switch ({mode}): {res!r}")
                    self.assertEqual(res["code"], "scope_mismatch", res)
                    self.assertEqual(
                        self._capture_db_state(db_path),
                        before,
                        f"DB must remain unchanged on t1->t2 switch ({mode})",
                    )

            # 3. Tenant switch t1 -> t2 on manual_heartbeat (both Read #1->#2 and Read #2->#3) must not consume slots or mutate DB.
            for switch_at in ("service", "inspection"):
                with self.subTest(tenant_switch_hb=switch_at):
                    db_path = self._db_path(f"w2_switch_hb_{switch_at}.sqlite3")
                    store = self._open_store(db_path)
                    svc = handoff.OfflineHandoffService(
                        store, handoff.SyntheticClock(clock_ts)
                    )
                    for ten in ("t1", "t2"):
                        store.sync_task_state(
                            SYN_BOARD, ten, "t_bb100002", 1, "owner-a", "running", "manual:owner-a", None
                        )
                    delivery = _FakeDelivery()
                    for ten in ("t1", "t2"):
                        hb_p = self._make_principal(
                            "owner-a",
                            board_id=SYN_BOARD,
                            tenant_id=ten,
                            task_id="t_bb100002",
                        )
                        delivery.slots[(SYN_BOARD, ten, "t_bb100002", 1)] = (
                            svc.inspect_task_for_heartbeat(hb_p, summary=f"check {ten}")
                        )
                    before_db = self._capture_db_state(db_path)
                    before_slots = set(delivery.slots.keys())

                    if switch_at == "service":
                        seq = [
                            _make_snap("t_bb100002", tenant="t1"),
                            _make_snap("t_bb100002", tenant="t2"),
                            _make_snap("t_bb100002", tenant="t2"),
                        ]
                    else:
                        seq = [
                            _make_snap("t_bb100002", tenant="t1"),
                            _make_snap("t_bb100002", tenant="t1"),
                            _make_snap("t_bb100002", tenant="t2"),
                        ]
                    idx = [0]

                    def _hb_switch_reval(b, t, tid, _seq=seq, _idx=idx):
                        snap = _seq[min(_idx[0], len(_seq) - 1)]
                        _idx[0] += 1
                        return snap

                    owner_ctx = _build_registered(
                        profile="owner-a",
                        policy_fn=lambda: _make_policy(t1_activity=True, t2_activity=True),
                        revalidator=_hb_switch_reval,
                        db_path=db_path,
                        held=True,
                        held_store=store,
                        held_svc=svc,
                        delivery=delivery,
                    )
                    res = owner_ctx.call(
                        "kanban_manual_heartbeat",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_bb100002",
                            "run_id": 1,
                            "note": "must not consume slot on switch",
                        },
                    )
                    self.assertIs(res["ok"], False, f"Expected refusal on hb switch ({switch_at}): {res!r}")
                    self.assertEqual(res["code"], "scope_mismatch", res)
                    self.assertEqual(delivery.consumed_calls, [], f"Slot consumed on refusal ({switch_at})")
                    self.assertEqual(set(delivery.slots.keys()), before_slots)
                    self.assertEqual(self._capture_db_state(db_path), before_db)

            # 4. Policy reload revokes activity_tools between auth and service/inspection resolution (held & unheld).
            for mode in ("held", "unheld"):
                with self.subTest(revoke_progress_mode=mode):
                    db_path = self._db_path(f"w2_revoke_prog_{mode}.sqlite3")
                    store = self._open_store(db_path)
                    svc = handoff.OfflineHandoffService(
                        store, handoff.SyntheticClock(clock_ts)
                    )
                    store.sync_task_state(
                        SYN_BOARD, "t1", "t_bb100003", 1, "owner-a", "running", "manual:owner-a", None
                    )
                    before = self._capture_db_state(db_path)
                    pol_calls = [0]

                    def _revoking_policy(_calls=pol_calls):
                        _calls[0] += 1
                        # Call 1 = initial_policy_loader at build, Call 2 = auth read #1, Call 3 = service read #2 (revoked!).
                        return _make_policy(t1_activity=(_calls[0] <= 2), t2_activity=False)

                    snap_t1 = _make_snap("t_bb100003", tenant="t1")
                    owner_ctx = _build_registered(
                        profile="owner-a",
                        policy_fn=_revoking_policy,
                        revalidator=lambda b, t, tid: snap_t1,
                        db_path=db_path,
                        held=(mode == "held"),
                        held_store=store,
                        held_svc=svc,
                    )
                    res = owner_ctx.call(
                        "kanban_progress",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_bb100003",
                            "run_id": 1,
                            "evidence": "must not advance after activity_tools revocation",
                        },
                    )
                    self.assertIs(res["ok"], False, f"Expected refusal after revocation ({mode}): {res!r}")
                    self.assertEqual(res["code"], "unauthorized", res)
                    self.assertEqual(self._capture_db_state(db_path), before)

            for revoke_at in ("service", "inspection"):
                with self.subTest(revoke_hb=revoke_at):
                    db_path = self._db_path(f"w2_revoke_hb_{revoke_at}.sqlite3")
                    store = self._open_store(db_path)
                    svc = handoff.OfflineHandoffService(
                        store, handoff.SyntheticClock(clock_ts)
                    )
                    store.sync_task_state(
                        SYN_BOARD, "t1", "t_bb100004", 1, "owner-a", "running", "manual:owner-a", None
                    )
                    delivery = _FakeDelivery()
                    hb_p = self._make_principal(
                        "owner-a",
                        board_id=SYN_BOARD,
                        tenant_id="t1",
                        task_id="t_bb100004",
                    )
                    delivery.slots[(SYN_BOARD, "t1", "t_bb100004", 1)] = (
                        svc.inspect_task_for_heartbeat(hb_p, summary="check before revoke")
                    )
                    before_db = self._capture_db_state(db_path)
                    before_slots = set(delivery.slots.keys())

                    pol_calls = [0]
                    allow_until = 2 if revoke_at == "service" else 3

                    def _revoking_hb_policy(_calls=pol_calls, _until=allow_until):
                        _calls[0] += 1
                        return _make_policy(t1_activity=(_calls[0] <= _until), t2_activity=False)

                    snap_t1 = _make_snap("t_bb100004", tenant="t1")
                    owner_ctx = _build_registered(
                        profile="owner-a",
                        policy_fn=_revoking_hb_policy,
                        revalidator=lambda b, t, tid: snap_t1,
                        db_path=db_path,
                        held=True,
                        held_store=store,
                        held_svc=svc,
                        delivery=delivery,
                    )
                    res = owner_ctx.call(
                        "kanban_manual_heartbeat",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_bb100004",
                            "run_id": 1,
                            "note": "must not consume slot on revoke",
                        },
                    )
                    self.assertIs(res["ok"], False, f"Expected refusal on hb revoke ({revoke_at}): {res!r}")
                    self.assertEqual(res["code"], "unauthorized", res)
                    self.assertEqual(delivery.consumed_calls, [], f"Slot consumed on revoke ({revoke_at})")
                    self.assertEqual(set(delivery.slots.keys()), before_slots)
                    self.assertEqual(self._capture_db_state(db_path), before_db)

            # 5. Tenant switch t1 -> t2 on H1 send and ACK must refuse without DB mutation.
            db_path_h1 = self._db_path("w2_switch_h1.sqlite3")
            store_h1 = self._open_store(db_path_h1)
            svc_h1 = handoff.OfflineHandoffService(
                store_h1, handoff.SyntheticClock(clock_ts)
            )
            store_h1.sync_task_state(
                SYN_BOARD, "t1", "t_bb100005", 1, "owner-a", "running", "manual:owner-a", None
            )
            h1_seed = svc_h1.create_handoff(
                self._make_principal(
                    "owner-a",
                    board_id=SYN_BOARD,
                    tenant_id="t1",
                    task_id="t_bb100005",
                ),
                {
                    "request_id": "req-switch-seed",
                    "recipient_id": "recip-a",
                    "report_kind": "intermediate",
                    "summary": "seeded t1 handoff",
                    "completed": "a",
                    "remaining": "b",
                    "next_action": "ack",
                },
            )
            before_h1_switch = self._capture_db_state(db_path_h1)

            for tool_name, profile, payload in (
                (
                    "kanban_handoff",
                    "owner-a",
                    {
                        "board": SYN_BOARD,
                        "task_id": "t_bb100005",
                        "run_id": 1,
                        "request_id": "req-switch-send",
                        "recipient": "recip-a",
                        "report": "intermediate",
                        "summary": "should fail on switch",
                        "completed": "a",
                        "remaining": "b",
                        "next_action": "ack",
                    },
                ),
                (
                    "kanban_ack",
                    "recip-a",
                    {
                        "board": SYN_BOARD,
                        "task_id": "t_bb100005",
                        "run_id": 1,
                        "handoff_id": h1_seed.handoff_id,
                    },
                ),
            ):
                with self.subTest(tenant_switch_h1=tool_name):
                    seq_h1 = [
                        _make_snap("t_bb100005", tenant="t1"),
                        _make_snap("t_bb100005", tenant="t2"),
                    ]
                    idx_h1 = [0]

                    def _h1_reval(b, t, tid, _seq=seq_h1, _idx=idx_h1):
                        snap = _seq[min(_idx[0], len(_seq) - 1)]
                        _idx[0] += 1
                        return snap

                    reg_h1 = _build_registered(
                        profile=profile,
                        policy_fn=lambda: _make_policy(t1_activity=True, t2_activity=False),
                        revalidator=_h1_reval,
                        db_path=db_path_h1,
                        held=True,
                        held_store=store_h1,
                        held_svc=svc_h1,
                    )
                    res_sw = reg_h1.call(tool_name, payload)
                    self.assertIs(res_sw["ok"], False, f"Expected refusal on {tool_name} switch: {res_sw!r}")
                    self.assertEqual(res_sw["code"], "scope_mismatch", res_sw)
                    self.assertEqual(self._capture_db_state(db_path_h1), before_h1_switch)

    def test_w2_02_same_run_stale_projection_preserves_b_progress_replay_anchor_and_genuine_reassignment(
        self,
    ) -> None:
        """Delayed same-run A projection must not clear current B's progress; genuine A->B and B->A must clear."""
        import card_predicate
        import handoff
        import watchdog

        with self._load_host_modules() as (_hs, _hb, host_policy, _hd, host_driver):
            db_path = self._db_path("w2_same_run_stale_projection.sqlite3")
            store = self._open_store(db_path)
            run_started = 1_700_320_000
            clock = handoff.SyntheticClock(run_started + 600)
            svc = handoff.OfflineHandoffService(store, clock)

            pol_res = host_policy.validate_policy(
                {
                    "version": 2,
                    "boards": [
                        {
                            "board": SYN_BOARD,
                            "tenant": SYN_TENANT,
                            "activity_tools": True,
                        }
                    ],
                },
                owner=SYN_OWNER,
            )
            self.assertTrue(pol_res.ok and pol_res.policy is not None)
            assert pol_res.policy is not None
            policy = pol_res.policy
            approved = (
                card_predicate.ApprovedBoardScope(
                    board_identity=SYN_BOARD, tenant=SYN_TENANT
                ),
            )

            def _make_snap(owner_id: str, claim_lock: str) -> card_predicate.CardSnapshot:
                return card_predicate.CardSnapshot(
                    board_identity=SYN_BOARD,
                    tenant=SYN_TENANT,
                    task=card_predicate.TaskRow(
                        id=SYN_TASK_PROG,
                        status="running",
                        assignee=owner_id,
                        tenant=SYN_TENANT,
                        current_run_id=1,
                        claim_lock=claim_lock,
                    ),
                    runs=(
                        card_predicate.RunRow(
                            id=1,
                            task_id=SYN_TASK_PROG,
                            status="running",
                            profile=owner_id,
                            claim_lock=claim_lock,
                            started_at=run_started,
                        ),
                    ),
                )

            snap_a = _make_snap(SYN_OWNER, f"manual:{SYN_OWNER}")
            snap_b = _make_snap(SYN_OTHER, f"manual:{SYN_OTHER}")
            snap_a_reassigned = _make_snap(SYN_OWNER, f"manual:{SYN_OWNER}")

            authoritative: list[card_predicate.CardSnapshot] = [snap_b]
            reval_in_txn: list[bool] = []
            txn_observations: list[tuple[str, tuple[bool, ...]]] = []

            def _revalidator(board: str, tenant: str | None, task_id: str):
                reval_in_txn.append(bool(store._conn.in_transaction))
                if board == SYN_BOARD and task_id == SYN_TASK_PROG:
                    return authoritative[0]
                return None

            def _run_projection(
                stage: str,
                snap: card_predicate.CardSnapshot,
                *,
                now_ts: float,
            ):
                reval_in_txn.clear()
                proj = host_driver.project_board_task_states(
                    slug=SYN_BOARD,
                    policy=policy,
                    activity_store=store,
                    running_snapshots=(snap,),
                    revalidator=_revalidator,
                    now_ts=now_ts,
                )
                txn_observations.append((stage, tuple(reval_in_txn)))
                return proj

            def _check_persisted_state(
                stage: str,
                *,
                expected_owner: str,
                expected_last_progress_at: int | float | None,
                expected_progress_seq: int,
            ) -> None:
                snap = store.get_task_snapshot(
                    board_id=SYN_BOARD,
                    tenant_id=SYN_TENANT,
                    task_id=SYN_TASK_PROG,
                )
                with self.subTest(stage=stage, check="snapshot_present"):
                    self.assertIsNotNone(snap)
                if snap is None:
                    return
                with self.subTest(stage=stage, check="owner_id"):
                    self.assertEqual(snap.owner_id, expected_owner)
                with self.subTest(stage=stage, check="last_progress_at"):
                    if expected_last_progress_at is None:
                        self.assertIsNone(snap.last_progress_at)
                    else:
                        self.assertEqual(snap.last_progress_at, expected_last_progress_at)
                with self.subTest(stage=stage, check="progress_seq"):
                    self.assertEqual(snap.progress_seq, expected_progress_seq)

            # 1. Project current B and accept B's evidence E at run_started + 600.
            proj_b1 = _run_projection("proj_b1", snap_b, now_ts=float(clock.now()))

            ctx_b = self._make_principal(
                SYN_OTHER,
                task_id=SYN_TASK_PROG,
            )
            t_b = clock.now()
            prog_b = svc.record_progress(ctx_b, evidence="owner B verified milestone")
            with self.subTest(stage="initial_b_progress", check="advanced"):
                self.assertTrue(prog_b.advanced)
            with self.subTest(stage="initial_b_progress", check="last_progress_at"):
                self.assertEqual(prog_b.last_progress_at, t_b)
            with self.subTest(stage="initial_b_progress", check="progress_seq"):
                self.assertEqual(prog_b.progress_seq, 1)
            _check_persisted_state(
                "before_delayed_a",
                expected_owner=SYN_OTHER,
                expected_last_progress_at=t_b,
                expected_progress_seq=1,
            )
            before_delayed_a = self._capture_db_state(db_path)

            # 2. Delayed stale A snapshot arrives while authoritative board state is B.
            proj_stale_a = _run_projection(
                "proj_stale_a", snap_a, now_ts=float(clock.now())
            )
            _check_persisted_state(
                "after_delayed_a",
                expected_owner=SYN_OTHER,
                expected_last_progress_at=t_b,
                expected_progress_seq=1,
            )
            with self.subTest(stage="after_delayed_a", check="db_unchanged"):
                self.assertEqual(
                    self._capture_db_state(db_path),
                    before_delayed_a,
                    "Delayed A snapshot must not overwrite B or clear B's last_progress_at",
                )

            # 3. Subsequent B reproject, duplicate replay, and healthy watchdog anchor all preserve t_b.
            proj_b2 = _run_projection("proj_b2", snap_b, now_ts=float(clock.now()))
            _check_persisted_state(
                "after_b_reproject",
                expected_owner=SYN_OTHER,
                expected_last_progress_at=t_b,
                expected_progress_seq=1,
            )

            clock.advance(50)
            replay_b = svc.record_progress(ctx_b, evidence="owner B verified milestone")
            with self.subTest(stage="duplicate_replay_b", check="advanced"):
                self.assertFalse(replay_b.advanced)
            with self.subTest(stage="duplicate_replay_b", check="duplicate"):
                self.assertTrue(replay_b.duplicate)
            with self.subTest(stage="duplicate_replay_b", check="last_progress_at"):
                self.assertEqual(replay_b.last_progress_at, t_b)
            with self.subTest(stage="duplicate_replay_b", check="progress_seq"):
                self.assertEqual(replay_b.progress_seq, 1)
            _check_persisted_state(
                "after_duplicate_replay_b",
                expected_owner=SYN_OTHER,
                expected_last_progress_at=t_b,
                expected_progress_seq=1,
            )

            dec_b = watchdog.evaluate_card_with_activity(
                snap_b,
                now_ts=run_started + 1000,
                approved_scopes=approved,
                h1_runtimes=(
                    watchdog.OfflineH1Runtime(service=svc, principal_resolver=lambda: None),
                ),
            )
            with self.subTest(stage="healthy_anchor_b", check="eligible"):
                self.assertFalse(dec_b.eligible)
            with self.subTest(stage="healthy_anchor_b", check="reason"):
                self.assertEqual(dec_b.reason, "healthy_within_threshold")
            with self.subTest(stage="healthy_anchor_b", check="anchor_ts"):
                self.assertEqual(dec_b.anchor_ts, t_b)

            # 4. Genuine reassignment B -> A (proves no arbitrary owner ordering) clears B's timestamp.
            authoritative[0] = snap_a_reassigned
            proj_a_genuine = _run_projection(
                "proj_a_genuine",
                snap_a_reassigned,
                now_ts=float(run_started + 1000),
            )
            _check_persisted_state(
                "after_genuine_b_to_a",
                expected_owner=SYN_OWNER,
                expected_last_progress_at=None,
                expected_progress_seq=1,
            )

            dec_a_stale = watchdog.evaluate_card_with_activity(
                snap_a_reassigned,
                now_ts=run_started + 1000,
                approved_scopes=approved,
                h1_runtimes=(
                    watchdog.OfflineH1Runtime(service=svc, principal_resolver=lambda: None),
                ),
            )
            with self.subTest(stage="genuine_b_to_a_anchor", check="eligible"):
                self.assertTrue(dec_a_stale.eligible)
            with self.subTest(stage="genuine_b_to_a_anchor", check="reason"):
                self.assertEqual(dec_a_stale.reason, "eligible_stale")
            with self.subTest(stage="genuine_b_to_a_anchor", check="anchor_ts"):
                self.assertEqual(dec_a_stale.anchor_ts, run_started)

            # 5. A records progress, delayed B is ignored, then genuine A -> B clears A's timestamp.
            ctx_a = self._make_principal(
                SYN_OWNER,
                task_id=SYN_TASK_PROG,
            )
            clock.advance(400)
            t_a = clock.now()
            prog_a = svc.record_progress(ctx_a, evidence="owner A verified milestone")
            with self.subTest(stage="progress_a", check="advanced"):
                self.assertTrue(prog_a.advanced)
            with self.subTest(stage="progress_a", check="last_progress_at"):
                self.assertEqual(prog_a.last_progress_at, t_a)
            with self.subTest(stage="progress_a", check="progress_seq"):
                self.assertEqual(prog_a.progress_seq, 2)
            _check_persisted_state(
                "before_delayed_b",
                expected_owner=SYN_OWNER,
                expected_last_progress_at=t_a,
                expected_progress_seq=2,
            )
            before_delayed_b = self._capture_db_state(db_path)

            proj_stale_b = _run_projection(
                "proj_stale_b", snap_b, now_ts=float(clock.now())
            )
            _check_persisted_state(
                "after_delayed_b",
                expected_owner=SYN_OWNER,
                expected_last_progress_at=t_a,
                expected_progress_seq=2,
            )
            with self.subTest(stage="after_delayed_b", check="db_unchanged"):
                self.assertEqual(
                    self._capture_db_state(db_path),
                    before_delayed_b,
                    "Delayed B snapshot must not overwrite A or clear A's last_progress_at",
                )

            authoritative[0] = snap_b
            proj_b_genuine = _run_projection(
                "proj_b_genuine", snap_b, now_ts=float(clock.now())
            )
            _check_persisted_state(
                "after_genuine_a_to_b",
                expected_owner=SYN_OTHER,
                expected_last_progress_at=None,
                expected_progress_seq=2,
            )

            # 6. Deferred internal callback and projection result assertions.
            for stage, observed in txn_observations:
                with self.subTest(stage=stage, check="revalidator_in_transaction"):
                    self.assertTrue(
                        observed and all(observed),
                        f"Authoritative revalidator must run inside write transaction ({stage}): {observed!r}",
                    )

            for stage, proj, expected_running, expected_left in (
                ("proj_b1", proj_b1, (SYN_TASK_PROG,), None),
                ("proj_stale_a", proj_stale_a, (), ()),
                ("proj_b2", proj_b2, (SYN_TASK_PROG,), None),
                ("proj_a_genuine", proj_a_genuine, (SYN_TASK_PROG,), None),
                ("proj_stale_b", proj_stale_b, (), ()),
                ("proj_b_genuine", proj_b_genuine, (SYN_TASK_PROG,), None),
            ):
                with self.subTest(stage=stage, check="projected_running"):
                    self.assertEqual(proj.projected_running, expected_running)
                if expected_left is not None:
                    with self.subTest(stage=stage, check="projected_left_running"):
                        self.assertEqual(proj.projected_left_running, expected_left)

    def test_w2_03_author_scoped_dedup_identical_a_repeat_before_b_without_normalization(
        self,
    ) -> None:
        """Exact identical evidence repeated by A before B verifies author scoping without normalization."""
        import handoff

        db_path = self._db_path("w2_author_identical_repeat.sqlite3")
        store = self._open_store(db_path)
        clock = handoff.SyntheticClock(1_700_330_000)
        svc = handoff.OfflineHandoffService(store, clock)
        store.sync_task_state(
            SYN_BOARD,
            SYN_TENANT,
            SYN_TASK_PROG,
            1,
            SYN_OWNER,
            "running",
            "claim-a",
            None,
        )
        ctx_a = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_PROG,
        )
        ctx_b = self._make_principal(
            SYN_OTHER,
            task_id=SYN_TASK_PROG,
        )
        exact_evidence = "verified artifact hash"

        # Owner A submits exact evidence, then repeats the exact same string before B.
        pa1 = svc.record_progress(ctx_a, evidence=exact_evidence)
        self.assertTrue(pa1.advanced)
        self.assertFalse(pa1.duplicate)
        self.assertEqual(pa1.progress_seq, 1)

        clock.advance(15)
        pa2 = svc.record_progress(ctx_a, evidence=exact_evidence)
        self.assertFalse(pa2.advanced)
        self.assertTrue(pa2.duplicate)
        self.assertEqual(pa2.progress_seq, 1)

        # Reassign to Owner B in same run -> exact same string must advance for B, then dedup on identical repeat.
        store.sync_task_state(
            SYN_BOARD,
            SYN_TENANT,
            SYN_TASK_PROG,
            1,
            SYN_OTHER,
            "running",
            "claim-b",
            None,
        )
        clock.advance(25)
        t_b = clock.now()
        pb1 = svc.record_progress(ctx_b, evidence=exact_evidence)
        self.assertTrue(pb1.advanced)
        self.assertFalse(pb1.duplicate)
        self.assertEqual(pb1.progress_seq, 2)
        self.assertEqual(pb1.last_progress_at, t_b)

        clock.advance(15)
        pb2 = svc.record_progress(ctx_b, evidence=exact_evidence)
        self.assertFalse(pb2.advanced)
        self.assertTrue(pb2.duplicate)
        self.assertEqual(pb2.progress_seq, 2)
        self.assertEqual(pb2.last_progress_at, t_b)

        # Reassign back to Owner A -> A's exact repeat is still duplicate.
        store.sync_task_state(
            SYN_BOARD,
            SYN_TENANT,
            SYN_TASK_PROG,
            1,
            SYN_OWNER,
            "running",
            "claim-a2",
            None,
        )
        clock.advance(15)
        pa3 = svc.record_progress(ctx_a, evidence=exact_evidence)
        self.assertFalse(pa3.advanced)
        self.assertTrue(pa3.duplicate)
        self.assertEqual(pa3.progress_seq, 2)

    def test_w4_01_heartbeat_final_denial_and_absent_binding_leave_db_and_slot_untouched(
        self,
    ) -> None:
        """Final inspection refusal, absent binding, or late denial must leave DB and actual slot untouched."""
        import card_predicate
        import handoff
        import watchdog

        with self._load_host_modules() as (_hs, _hb, host_policy, _hd, host_driver):
            clock_ts = 1_700_340_000

            def _make_policy(*, t1_activity: bool = True, t2_activity: bool = True) -> dict[str, object]:
                return {
                    "version": 2,
                    "boards": [
                        {
                            "board": SYN_BOARD,
                            "tenant": "t1",
                            "activity_tools": t1_activity,
                        },
                        {
                            "board": SYN_BOARD,
                            "tenant": "t2",
                            "activity_tools": t2_activity,
                        },
                    ],
                }

            class _FakeCtx:
                def __init__(self, profile: str, policy_fn) -> None:
                    self.profile_name = profile
                    self._policy_fn = policy_fn

                def sdk_profiles(self):
                    return ((self.profile_name,), self.profile_name)

                def process_role(self):
                    return "cli"

                def get_config(self, key: str):
                    if key == "policy":
                        return self._policy_fn()
                    return None

            class _FakeBoardStore:
                def __init__(self, store_obj: handoff.SQLiteHandoffStore, *, owned: bool) -> None:
                    self.activity_store = store_obj
                    self._owned = owned
                    self._closed = False

                def check_board_identity(self) -> None:
                    return None

                def close(self) -> None:
                    self._closed = True
                    if self._owned:
                        self.activity_store.close()

            class _FakeHeld:
                def __init__(self, store_obj: handoff.SQLiteHandoffStore, svc_obj) -> None:
                    self.board_store = _FakeBoardStore(store_obj, owned=False)
                    self.board_service = svc_obj

            class _FakeEngine:
                def __init__(self, held: dict[str, object]) -> None:
                    self.stopped = False
                    self._held_boards = held

            class _FakeDelivery:
                def __init__(self) -> None:
                    self.consumed_calls: list[tuple[str, str, str, int]] = []
                    self.slots: dict[tuple[str, str, str, int], handoff.SyntheticInspection] = {}

                def consume_heartbeat_inspection(
                    self, *, board: str, tenant: str, task_id: str, run_id: int
                ):
                    self.consumed_calls.append((board, tenant, task_id, run_id))
                    return self.slots.pop((board, tenant, task_id, run_id), None)

            def _make_snap(task_id: str, *, tenant: str) -> card_predicate.CardSnapshot:
                return card_predicate.CardSnapshot(
                    board_identity=SYN_BOARD,
                    tenant=tenant,
                    task=card_predicate.TaskRow(
                        id=task_id,
                        status="running",
                        assignee="owner-a",
                        tenant=tenant,
                        current_run_id=1,
                        claim_lock="manual:owner-a",
                    ),
                    runs=(
                        card_predicate.RunRow(
                            id=1,
                            task_id=task_id,
                            status="running",
                            profile="owner-a",
                            claim_lock="manual:owner-a",
                            started_at=clock_ts - 100,
                        ),
                    ),
                )

            def _build_registered(
                *,
                policy_fn,
                revalidator,
                db_path: str,
                held: bool,
                held_store: handoff.SQLiteHandoffStore,
                held_svc: handoff.OfflineHandoffService,
                delivery: _FakeDelivery | None,
            ) -> _SyntheticPluginContext:
                scope = host_policy.PluginScope.capture_at_register(
                    _FakeCtx("owner-a", policy_fn)
                )
                engine = (
                    _FakeEngine({SYN_BOARD: _FakeHeld(held_store, held_svc)})
                    if held
                    else None
                )

                def _open_store(slug: str, **_kw):
                    self.assertEqual(slug, SYN_BOARD)
                    return _FakeBoardStore(handoff.SQLiteHandoffStore(db_path), owned=True)

                runtime = host_driver.build_host_tool_runtime(
                    scope=scope,
                    engine=engine,
                    delivery=delivery,
                    clock=lambda: clock_ts,
                    open_board_store=_open_store,
                    snapshot_revalidator=revalidator,
                )
                self.assertIsNotNone(runtime)
                assert runtime is not None
                reg = _SyntheticPluginContext()
                watchdog.register_h1_tools(reg, offline_runtime=runtime)
                return reg

            seed_variants = (
                ("diff_claim_token", "manual:prior-claim", None),
                ("diff_hold_reason", "manual:owner-a", "prior_hold"),
            )

            # 1. t1,t1,t2 tenant switch at final inspection (held & unheld, both non-exact seeds).
            for mode in ("held", "unheld"):
                for seed_name, seeded_claim, seeded_hold in seed_variants:
                    with self.subTest(case="t1_t1_t2_final", mode=mode, seed=seed_name):
                        db_path = self._db_path(f"w4_hb_t1t1t2_{mode}_{seed_name}.sqlite3")
                        store = self._open_store(db_path)
                        svc = handoff.OfflineHandoffService(
                            store, handoff.SyntheticClock(clock_ts)
                        )
                        task_id = "t_d4000001"
                        store.sync_task_state(
                            SYN_BOARD, "t1", task_id, 1, "owner-a", "running", seeded_claim, seeded_hold
                        )
                        store.sync_task_state(
                            SYN_BOARD, "t2", task_id, 1, "owner-a", "running", seeded_claim, seeded_hold
                        )
                        delivery = _FakeDelivery()
                        insp_t1 = svc.inspect_task_for_heartbeat(
                            self._make_principal(
                                "owner-a",
                                board_id=SYN_BOARD,
                                tenant_id="t1",
                                task_id=task_id,
                            ),
                            summary="valid t1 inspection",
                        )
                        insp_t2 = svc.inspect_task_for_heartbeat(
                            self._make_principal(
                                "owner-a",
                                board_id=SYN_BOARD,
                                tenant_id="t2",
                                task_id=task_id,
                            ),
                            summary="valid t2 inspection",
                        )
                        delivery.slots[(SYN_BOARD, "t1", task_id, 1)] = insp_t1
                        delivery.slots[(SYN_BOARD, "t2", task_id, 1)] = insp_t2
                        before_db = self._capture_db_state(db_path)

                        seq = [
                            _make_snap(task_id, tenant="t1"),
                            _make_snap(task_id, tenant="t1"),
                            _make_snap(task_id, tenant="t2"),
                        ]
                        idx = [0]

                        def _reval(b, t, tid, _seq=seq, _idx=idx):
                            snap = _seq[min(_idx[0], len(_seq) - 1)]
                            _idx[0] += 1
                            return snap

                        owner_ctx = _build_registered(
                            policy_fn=lambda: _make_policy(t1_activity=True, t2_activity=True),
                            revalidator=_reval,
                            db_path=db_path,
                            held=(mode == "held"),
                            held_store=store,
                            held_svc=svc,
                            delivery=delivery,
                        )
                        res = owner_ctx.call(
                            "kanban_manual_heartbeat",
                            {
                                "board": SYN_BOARD,
                                "task_id": task_id,
                                "run_id": 1,
                                "note": "must fail cleanly at final inspection",
                            },
                        )
                        with self.subTest(check="ok"):
                            self.assertIs(res.get("ok"), False, res)
                        with self.subTest(check="reason"):
                            self.assertEqual(res.get("code"), "scope_mismatch", res)
                        with self.subTest(check="persisted_state"):
                            self.assertEqual(
                                self._capture_db_state(db_path),
                                before_db,
                                f"DB mutated before final inspection refusal ({mode}, {seed_name})",
                            )
                        with self.subTest(check="consume_count"):
                            self.assertEqual(delivery.consumed_calls, [])
                        with self.subTest(check="slot_t1"):
                            self.assertIs(
                                delivery.slots.get((SYN_BOARD, "t1", task_id, 1)),
                                insp_t1,
                            )
                        with self.subTest(check="slot_t2"):
                            self.assertIs(
                                delivery.slots.get((SYN_BOARD, "t2", task_id, 1)),
                                insp_t2,
                            )

            # 2. Policy revocation at final inspection (held & unheld, both non-exact seeds).
            for mode in ("held", "unheld"):
                for seed_name, seeded_claim, seeded_hold in seed_variants:
                    with self.subTest(case="revoke_final", mode=mode, seed=seed_name):
                        db_path = self._db_path(f"w4_hb_revoke_{mode}_{seed_name}.sqlite3")
                        store = self._open_store(db_path)
                        svc = handoff.OfflineHandoffService(
                            store, handoff.SyntheticClock(clock_ts)
                        )
                        task_id = "t_d4000002"
                        store.sync_task_state(
                            SYN_BOARD, "t1", task_id, 1, "owner-a", "running", seeded_claim, seeded_hold
                        )
                        delivery = _FakeDelivery()
                        insp_t1 = svc.inspect_task_for_heartbeat(
                            self._make_principal(
                                "owner-a",
                                board_id=SYN_BOARD,
                                tenant_id="t1",
                                task_id=task_id,
                            ),
                            summary="valid t1 inspection before revoke",
                        )
                        delivery.slots[(SYN_BOARD, "t1", task_id, 1)] = insp_t1
                        before_db = self._capture_db_state(db_path)

                        pol_calls = [0]

                        def _revoking_pol(_calls=pol_calls):
                            _calls[0] += 1
                            # Call 1 = init, Call 2 = auth, Call 3 = service, Call 4 = final inspection (revoked).
                            return _make_policy(t1_activity=(_calls[0] <= 3), t2_activity=False)

                        snap_t1 = _make_snap(task_id, tenant="t1")
                        owner_ctx = _build_registered(
                            policy_fn=_revoking_pol,
                            revalidator=lambda b, t, tid: snap_t1,
                            db_path=db_path,
                            held=(mode == "held"),
                            held_store=store,
                            held_svc=svc,
                            delivery=delivery,
                        )
                        res = owner_ctx.call(
                            "kanban_manual_heartbeat",
                            {
                                "board": SYN_BOARD,
                                "task_id": task_id,
                                "run_id": 1,
                                "note": "must fail cleanly on final revoke",
                            },
                        )
                        with self.subTest(check="ok"):
                            self.assertIs(res.get("ok"), False, res)
                        with self.subTest(check="reason"):
                            self.assertEqual(res.get("code"), "unauthorized", res)
                        with self.subTest(check="persisted_state"):
                            self.assertEqual(
                                self._capture_db_state(db_path),
                                before_db,
                                f"DB mutated before final revoke refusal ({mode}, {seed_name})",
                            )
                        with self.subTest(check="consume_count"):
                            self.assertEqual(delivery.consumed_calls, [])
                        with self.subTest(check="slot_contents"):
                            self.assertIs(
                                delivery.slots.get((SYN_BOARD, "t1", task_id, 1)),
                                insp_t1,
                            )

            # 3. Absent inspection binding (delivery=None) must refuse before any DB sync (held & unheld).
            for mode in ("held", "unheld"):
                for seed_name, seeded_claim, seeded_hold in seed_variants:
                    with self.subTest(case="absent_binding", mode=mode, seed=seed_name):
                        db_path = self._db_path(f"w4_hb_nobind_{mode}_{seed_name}.sqlite3")
                        store = self._open_store(db_path)
                        svc = handoff.OfflineHandoffService(
                            store, handoff.SyntheticClock(clock_ts)
                        )
                        task_id = "t_d4000003"
                        store.sync_task_state(
                            SYN_BOARD, "t1", task_id, 1, "owner-a", "running", seeded_claim, seeded_hold
                        )
                        before_db = self._capture_db_state(db_path)

                        snap_t1 = _make_snap(task_id, tenant="t1")
                        owner_ctx = _build_registered(
                            policy_fn=lambda: _make_policy(t1_activity=True, t2_activity=False),
                            revalidator=lambda b, t, tid: snap_t1,
                            db_path=db_path,
                            held=(mode == "held"),
                            held_store=store,
                            held_svc=svc,
                            delivery=None,
                        )
                        res = owner_ctx.call(
                            "kanban_manual_heartbeat",
                            {
                                "board": SYN_BOARD,
                                "task_id": task_id,
                                "run_id": 1,
                                "note": "must fail without inspection binding",
                            },
                        )
                        with self.subTest(check="ok"):
                            self.assertIs(res.get("ok"), False, res)
                        with self.subTest(check="reason"):
                            self.assertEqual(res.get("code"), "unqualified_binding", res)
                        with self.subTest(check="persisted_state"):
                            self.assertEqual(
                                self._capture_db_state(db_path),
                                before_db,
                                f"DB mutated despite absent inspection binding ({mode}, {seed_name})",
                            )

            # 4. Late denial on invalid note must not eagerly pop inspection slot or partially sync DB.
            for mode in ("held", "unheld"):
                with self.subTest(case="late_invalid_note", mode=mode):
                    db_path = self._db_path(f"w4_hb_badnote_{mode}.sqlite3")
                    store = self._open_store(db_path)
                    svc = handoff.OfflineHandoffService(
                        store, handoff.SyntheticClock(clock_ts)
                    )
                    task_id = "t_d4000004"
                    store.sync_task_state(
                        SYN_BOARD, "t1", task_id, 1, "owner-a", "running", "manual:prior-claim", None
                    )
                    delivery = _FakeDelivery()
                    insp_t1 = svc.inspect_task_for_heartbeat(
                        self._make_principal(
                            "owner-a",
                            board_id=SYN_BOARD,
                            tenant_id="t1",
                            task_id=task_id,
                        ),
                        summary="valid inspection preserved on bad note",
                    )
                    delivery.slots[(SYN_BOARD, "t1", task_id, 1)] = insp_t1
                    before_db = self._capture_db_state(db_path)

                    snap_t1 = _make_snap(task_id, tenant="t1")
                    owner_ctx = _build_registered(
                        policy_fn=lambda: _make_policy(t1_activity=True, t2_activity=False),
                        revalidator=lambda b, t, tid: snap_t1,
                        db_path=db_path,
                        held=(mode == "held"),
                        held_store=store,
                        held_svc=svc,
                        delivery=delivery,
                    )
                    res = owner_ctx.call(
                        "kanban_manual_heartbeat",
                        {
                            "board": SYN_BOARD,
                            "task_id": task_id,
                            "run_id": 1,
                            "note": "bad\nnewline",
                        },
                    )
                    with self.subTest(check="ok"):
                        self.assertIs(res.get("ok"), False, res)
                    with self.subTest(check="reason"):
                        self.assertEqual(res.get("code"), "validation_error", res)
                    with self.subTest(check="persisted_state"):
                        self.assertEqual(self._capture_db_state(db_path), before_db)
                    with self.subTest(check="consume_count"):
                        self.assertEqual(delivery.consumed_calls, [])
                    with self.subTest(check="slot_contents"):
                        self.assertIs(
                            delivery.slots.get((SYN_BOARD, "t1", task_id, 1)),
                            insp_t1,
                        )

            # 5. Positive control: valid t1 with non-exact seed commits sync + heartbeat and consumes slot once.
            with self.subTest(case="positive_control_held"):
                db_path = self._db_path("w4_hb_positive_held.sqlite3")
                store = self._open_store(db_path)
                svc = handoff.OfflineHandoffService(
                    store, handoff.SyntheticClock(clock_ts)
                )
                task_id = "t_d4000005"
                store.sync_task_state(
                    SYN_BOARD, "t1", task_id, 1, "owner-a", "running", "manual:prior-claim", None
                )
                delivery = _FakeDelivery()
                insp_t1 = svc.inspect_task_for_heartbeat(
                    self._make_principal(
                        "owner-a",
                        board_id=SYN_BOARD,
                        tenant_id="t1",
                        task_id=task_id,
                    ),
                    summary="valid positive control inspection",
                )
                delivery.slots[(SYN_BOARD, "t1", task_id, 1)] = insp_t1

                snap_t1 = _make_snap(task_id, tenant="t1")
                owner_ctx = _build_registered(
                    policy_fn=lambda: _make_policy(t1_activity=True, t2_activity=False),
                    revalidator=lambda b, t, tid: snap_t1,
                    db_path=db_path,
                    held=True,
                    held_store=store,
                    held_svc=svc,
                    delivery=delivery,
                )
                res = owner_ctx.call(
                    "kanban_manual_heartbeat",
                    {
                        "board": SYN_BOARD,
                        "task_id": task_id,
                        "run_id": 1,
                        "note": "alive positive control",
                    },
                )
                with self.subTest(check="ok"):
                    self.assertIs(res.get("ok"), True, res)
                with self.subTest(check="control_effects"):
                    hb = res.get("heartbeat")
                    hb_dict = hb if isinstance(hb, dict) else {}
                    with self.subTest(field="recorded"):
                        self.assertIs(hb_dict.get("recorded"), True, res)
                    with self.subTest(field="heartbeat_count"):
                        self.assertEqual(hb_dict.get("heartbeat_count"), 1, res)
                with self.subTest(check="consume_count"):
                    self.assertEqual(
                        delivery.consumed_calls, [(SYN_BOARD, "t1", task_id, 1)]
                    )
                with self.subTest(check="slot_contents"):
                    self.assertNotIn((SYN_BOARD, "t1", task_id, 1), delivery.slots)
                with self.subTest(check="persisted_state"):
                    persisted = store.get_task_snapshot(
                        board_id=SYN_BOARD, tenant_id="t1", task_id=task_id
                    )
                    with self.subTest(field="claim_token"):
                        self.assertEqual(
                            getattr(persisted, "claim_token", None),
                            "manual:owner-a",
                            res,
                        )
                    with self.subTest(field="manual_heartbeat_count"):
                        self.assertEqual(
                            getattr(persisted, "manual_heartbeat_count", None),
                            1,
                            res,
                        )

    def test_w4_02_same_owner_writes_revalidate_inside_serialized_write_after_wait(
        self,
    ) -> None:
        """Same-owner/insert/new-run writes must revalidate bound operation inside serialized write after waits."""
        import threading

        import card_predicate
        import handoff
        import watchdog

        with self._load_host_modules() as (_hs, _hb, host_policy, _hd, host_driver):
            clock_ts = 1_700_350_000

            def _make_policy(
                *,
                t1_activity: bool = True,
                t2_activity: bool = False,
                include_t1: bool = True,
            ) -> dict[str, object]:
                boards: list[dict[str, object]] = []
                if include_t1:
                    boards.append(
                        {
                            "board": SYN_BOARD,
                            "tenant": "t1",
                            "activity_tools": t1_activity,
                        }
                    )
                boards.append(
                    {
                        "board": SYN_BOARD,
                        "tenant": "t2",
                        "activity_tools": t2_activity,
                    }
                )
                return {
                    "version": 2,
                    "boards": boards,
                }

            class _FakeCtx:
                def __init__(self, profile: str, policy_fn) -> None:
                    self.profile_name = profile
                    self._policy_fn = policy_fn

                def sdk_profiles(self):
                    return ((self.profile_name,), self.profile_name)

                def process_role(self):
                    return "cli"

                def get_config(self, key: str):
                    if key == "policy":
                        return self._policy_fn()
                    return None

            class _WaitHookStore(handoff.SQLiteHandoffStore):
                def __init__(self, db_path: str, *, on_before_write=None) -> None:
                    self._on_before_write = None
                    self._in_worker_write = False
                    super().__init__(db_path)
                    self._on_before_write = on_before_write

                @contextlib.contextmanager
                def transaction(self, *, write: bool):
                    if write and self._on_before_write is not None:
                        self._on_before_write()
                    with super().transaction(write=write) as cur:
                        if write:
                            self._in_worker_write = True
                        try:
                            yield cur
                        finally:
                            if write:
                                self._in_worker_write = False

            class _FakeBoardStore:
                def __init__(self, store_obj: handoff.SQLiteHandoffStore, *, owned: bool) -> None:
                    self.activity_store = store_obj
                    self._owned = owned
                    self._closed = False

                def check_board_identity(self) -> None:
                    return None

                def close(self) -> None:
                    self._closed = True
                    if self._owned:
                        self.activity_store.close()

            class _FakeHeld:
                def __init__(self, store_obj: handoff.SQLiteHandoffStore, svc_obj) -> None:
                    self.board_store = _FakeBoardStore(store_obj, owned=False)
                    self.board_service = svc_obj

            class _FakeEngine:
                def __init__(self, held: dict[str, object]) -> None:
                    self.stopped = False
                    self._held_boards = held

            class _FakeDelivery:
                def __init__(self) -> None:
                    self.consumed_calls: list[tuple[str, str, str, int]] = []
                    self.slots: dict[tuple[str, str, str, int], handoff.SyntheticInspection] = {}

                def consume_heartbeat_inspection(
                    self, *, board: str, tenant: str, task_id: str, run_id: int
                ):
                    self.consumed_calls.append((board, tenant, task_id, run_id))
                    return self.slots.pop((board, tenant, task_id, run_id), None)

            def _make_snap(
                task_id: str,
                *,
                tenant: str,
                assignee: str = "owner-a",
                run_id: int = 1,
            ) -> card_predicate.CardSnapshot:
                return card_predicate.CardSnapshot(
                    board_identity=SYN_BOARD,
                    tenant=tenant,
                    task=card_predicate.TaskRow(
                        id=task_id,
                        status="running",
                        assignee=assignee,
                        tenant=tenant,
                        current_run_id=run_id,
                        claim_lock=f"manual:{assignee}",
                    ),
                    runs=(
                        card_predicate.RunRow(
                            id=run_id,
                            task_id=task_id,
                            status="running",
                            profile=assignee,
                            claim_lock=f"manual:{assignee}",
                            started_at=clock_ts - 100,
                        ),
                    ),
                )

            def _run_with_wait(
                *,
                mode: str,
                profile: str,
                db_path: str,
                held_store: _WaitHookStore,
                held_svc: handoff.OfflineHandoffService,
                policy_fn,
                revalidator_inner,
                mutate_during_wait,
                delivery: _FakeDelivery | None = None,
                tool_name: str,
                payload: dict[str, object],
            ) -> tuple[dict[str, object], list[bool], int]:
                open_calls = [0]
                active_stores: list[handoff.SQLiteHandoffStore] = (
                    [held_store] if mode == "held" else []
                )
                in_txn_obs: list[bool] = []

                def _reval(b, t, tid):
                    in_txn = any(
                        bool(getattr(st, "_conn", None) and st._conn.in_transaction)
                        for st in active_stores
                    )
                    in_txn_obs.append(in_txn)
                    return revalidator_inner(b, t, tid)

                if mode == "held":
                    lock_held = threading.Event()
                    worker_waiting = threading.Event()
                    holder_done = threading.Event()
                    hook_fired = [False]

                    def _reval_held(b, t, tid):
                        in_txn_obs.append(
                            bool(held_store._in_worker_write)
                            and bool(held_store._conn.in_transaction)
                        )
                        return revalidator_inner(b, t, tid)

                    def _holder():
                        with handoff.SQLiteHandoffStore.transaction(held_store, write=True):
                            lock_held.set()
                            worker_waiting.wait(timeout=5.0)
                            if mutate_during_wait is not None:
                                mutate_during_wait()
                        holder_done.set()

                    def _on_before_write():
                        if not hook_fired[0]:
                            hook_fired[0] = True
                            worker_waiting.set()

                    held_store._on_before_write = _on_before_write

                    scope = host_policy.PluginScope.capture_at_register(
                        _FakeCtx(profile, policy_fn)
                    )
                    engine = _FakeEngine({SYN_BOARD: _FakeHeld(held_store, held_svc)})
                    runtime = host_driver.build_host_tool_runtime(
                        scope=scope,
                        engine=engine,
                        delivery=delivery,
                        clock=lambda: clock_ts,
                        snapshot_revalidator=_reval_held,
                    )
                    self.assertIsNotNone(runtime)
                    assert runtime is not None
                    reg = _SyntheticPluginContext()
                    watchdog.register_h1_tools(reg, offline_runtime=runtime)

                    t = threading.Thread(target=_holder, daemon=True)
                    t.start()
                    try:
                        self.assertTrue(lock_held.wait(timeout=5.0))
                        res = reg.call(tool_name, payload)
                    finally:
                        worker_waiting.set()
                        t.join(timeout=5.0)
                        held_store._on_before_write = None
                    self.assertTrue(holder_done.is_set())
                    return res, in_txn_obs, open_calls[0]

                # Unheld mode: deterministic mutation on entering the serialized write lock after pre-lock reads.
                hook_fired = [False]

                def _on_before_write_unheld():
                    if not hook_fired[0]:
                        hook_fired[0] = True
                        if mutate_during_wait is not None:
                            mutate_during_wait()

                def _open_store(slug: str, **_kw):
                    self.assertEqual(slug, SYN_BOARD)
                    open_calls[0] += 1
                    st = _WaitHookStore(db_path, on_before_write=_on_before_write_unheld)
                    active_stores.append(st)

                    class _TrackingBoardStore(_FakeBoardStore):
                        def close(self_bs) -> None:
                            if st in active_stores:
                                active_stores.remove(st)
                            super().close()

                    return _TrackingBoardStore(st, owned=True)

                scope = host_policy.PluginScope.capture_at_register(
                    _FakeCtx(profile, policy_fn)
                )
                runtime = host_driver.build_host_tool_runtime(
                    scope=scope,
                    engine=None,
                    delivery=delivery,
                    clock=lambda: clock_ts,
                    open_board_store=_open_store,
                    snapshot_revalidator=_reval,
                )
                self.assertIsNotNone(runtime)
                assert runtime is not None
                reg = _SyntheticPluginContext()
                watchdog.register_h1_tools(reg, offline_runtime=runtime)
                res = reg.call(tool_name, payload)
                return res, in_txn_obs, open_calls[0]

            # 1. Same-owner / insert / new-run kanban_progress: switch tenant or revoke activity during wait (held & unheld).
            for mode in ("held", "unheld"):
                for precond in ("same_owner", "insert", "new_run"):
                    for mutation in ("switch_tenant", "revoke_activity", "control_ok"):
                        with self.subTest(
                            op="progress", mode=mode, precond=precond, mutation=mutation
                        ):
                            db_path = self._db_path(
                                f"w4_wait_prog_{mode}_{precond}_{mutation}.sqlite3"
                            )
                            store = _WaitHookStore(db_path)
                            self._stores.append(store)
                            svc = handoff.OfflineHandoffService(
                                store, handoff.SyntheticClock(clock_ts)
                            )
                            task_id = "t_e4000001"
                            target_run = 2 if precond == "new_run" else 1
                            if precond == "same_owner":
                                store.sync_task_state(
                                    SYN_BOARD, "t1", task_id, 1, "owner-a", "running", "manual:prior-claim", None
                                )
                            elif precond == "new_run":
                                store.sync_task_state(
                                    SYN_BOARD, "t1", task_id, 1, "owner-a", "running", "manual:owner-a", None
                                )
                            # precond == "insert": intentionally leave task_state empty.
                            before_db = self._capture_db_state(db_path)

                            cur_tenant = ["t1"]
                            cur_t1_act = [True]

                            def _mutate(_m=mutation, _ten=cur_tenant, _act=cur_t1_act):
                                if _m == "switch_tenant":
                                    _ten[0] = "t2"
                                elif _m == "revoke_activity":
                                    _act[0] = False

                            res, in_txn_obs, open_calls = _run_with_wait(
                                mode=mode,
                                profile="owner-a",
                                db_path=db_path,
                                held_store=store,
                                held_svc=svc,
                                policy_fn=lambda _act=cur_t1_act: _make_policy(
                                    t1_activity=_act[0], t2_activity=False
                                ),
                                revalidator_inner=lambda b, t, tid, _ten=cur_tenant, _r=target_run: _make_snap(
                                    tid, tenant=_ten[0], run_id=_r
                                ),
                                mutate_during_wait=_mutate if mutation != "control_ok" else None,
                                tool_name="kanban_progress",
                                payload={
                                    "board": SYN_BOARD,
                                    "task_id": task_id,
                                    "run_id": target_run,
                                    "evidence": f"wait test {mode} {precond} {mutation}",
                                },
                            )
                            with self.subTest(check="worker_txn"):
                                self.assertTrue(
                                    any(in_txn_obs),
                                    f"Expected revalidation inside write transaction ({mode}, {precond}, {mutation}): {in_txn_obs!r}",
                                )
                            if mode == "unheld":
                                with self.subTest(check="open_telemetry"):
                                    self.assertEqual(
                                        open_calls,
                                        1,
                                        f"Unheld progress must open store once without separate pre-write sync ({precond}, {mutation})",
                                    )
                            if mutation == "switch_tenant":
                                with self.subTest(check="ok"):
                                    self.assertIs(res.get("ok"), False, res)
                                with self.subTest(check="reason"):
                                    self.assertEqual(
                                        res.get("code"), "scope_mismatch", res
                                    )
                                with self.subTest(check="persisted_state"):
                                    self.assertEqual(
                                        self._capture_db_state(db_path), before_db
                                    )
                            elif mutation == "revoke_activity":
                                with self.subTest(check="ok"):
                                    self.assertIs(res.get("ok"), False, res)
                                with self.subTest(check="reason"):
                                    self.assertEqual(
                                        res.get("code"), "unauthorized", res
                                    )
                                with self.subTest(check="persisted_state"):
                                    self.assertEqual(
                                        self._capture_db_state(db_path), before_db
                                    )
                            else:
                                with self.subTest(check="ok"):
                                    self.assertIs(res.get("ok"), True, res)
                                with self.subTest(check="control_effects"):
                                    progress = res.get("progress")
                                    self.assertEqual(
                                        progress.get("progress_seq")
                                        if isinstance(progress, dict)
                                        else None,
                                        1,
                                        res,
                                    )
                                with self.subTest(check="persisted_state"):
                                    snap = store.get_task_snapshot(
                                        board_id=SYN_BOARD,
                                        tenant_id="t1",
                                        task_id=task_id,
                                    )
                                    with self.subTest(field="current_manual_run_id"):
                                        self.assertEqual(
                                            getattr(
                                                snap, "current_manual_run_id", None
                                            ),
                                            target_run,
                                            res,
                                        )
                                    with self.subTest(field="claim_token"):
                                        self.assertEqual(
                                            getattr(snap, "claim_token", None),
                                            "manual:owner-a",
                                            res,
                                        )

            # 2. Same-owner kanban_manual_heartbeat during wait (held): switch tenant / revoke activity / legitimate control.
            for mutation in ("switch_tenant", "revoke_activity", "control_ok"):
                with self.subTest(op="heartbeat", mode="held", mutation=mutation):
                    db_path = self._db_path(f"w4_wait_hb_{mutation}.sqlite3")
                    store = _WaitHookStore(db_path)
                    self._stores.append(store)
                    svc = handoff.OfflineHandoffService(
                        store, handoff.SyntheticClock(clock_ts)
                    )
                    task_id = "t_e4000002"
                    store.sync_task_state(
                        SYN_BOARD, "t1", task_id, 1, "owner-a", "running", "manual:prior-claim", None
                    )
                    delivery = _FakeDelivery()
                    insp = svc.inspect_task_for_heartbeat(
                        self._make_principal(
                            "owner-a",
                            board_id=SYN_BOARD,
                            tenant_id="t1",
                            task_id=task_id,
                        ),
                        summary="valid inspection before wait",
                    )
                    delivery.slots[(SYN_BOARD, "t1", task_id, 1)] = insp
                    before_db = self._capture_db_state(db_path)

                    cur_tenant = ["t1"]
                    cur_t1_act = [True]

                    def _mutate_hb(_m=mutation, _ten=cur_tenant, _act=cur_t1_act):
                        if _m == "switch_tenant":
                            _ten[0] = "t2"
                        elif _m == "revoke_activity":
                            _act[0] = False

                    res, in_txn_obs, _opens = _run_with_wait(
                        mode="held",
                        profile="owner-a",
                        db_path=db_path,
                        held_store=store,
                        held_svc=svc,
                        policy_fn=lambda _act=cur_t1_act: _make_policy(
                            t1_activity=_act[0], t2_activity=True
                        ),
                        revalidator_inner=lambda b, t, tid, _ten=cur_tenant: _make_snap(
                            tid, tenant=_ten[0]
                        ),
                        mutate_during_wait=_mutate_hb if mutation != "control_ok" else None,
                        delivery=delivery,
                        tool_name="kanban_manual_heartbeat",
                        payload={
                            "board": SYN_BOARD,
                            "task_id": task_id,
                            "run_id": 1,
                            "note": f"hb wait {mutation}",
                        },
                    )
                    with self.subTest(check="worker_txn"):
                        self.assertTrue(any(in_txn_obs), in_txn_obs)
                    if mutation == "switch_tenant":
                        with self.subTest(check="ok"):
                            self.assertIs(res.get("ok"), False, res)
                        with self.subTest(check="reason"):
                            self.assertEqual(res.get("code"), "scope_mismatch", res)
                        with self.subTest(check="persisted_state"):
                            self.assertEqual(
                                self._capture_db_state(db_path), before_db
                            )
                        with self.subTest(check="consume_count"):
                            self.assertEqual(delivery.consumed_calls, [])
                        with self.subTest(check="slot_contents"):
                            self.assertIs(
                                delivery.slots.get((SYN_BOARD, "t1", task_id, 1)),
                                insp,
                            )
                    elif mutation == "revoke_activity":
                        with self.subTest(check="ok"):
                            self.assertIs(res.get("ok"), False, res)
                        with self.subTest(check="reason"):
                            self.assertEqual(res.get("code"), "unauthorized", res)
                        with self.subTest(check="persisted_state"):
                            self.assertEqual(
                                self._capture_db_state(db_path), before_db
                            )
                        with self.subTest(check="consume_count"):
                            self.assertEqual(delivery.consumed_calls, [])
                        with self.subTest(check="slot_contents"):
                            self.assertIs(
                                delivery.slots.get((SYN_BOARD, "t1", task_id, 1)),
                                insp,
                            )
                    else:
                        with self.subTest(check="ok"):
                            self.assertIs(res.get("ok"), True, res)
                        with self.subTest(check="control_effects"):
                            hb = res.get("heartbeat")
                            self.assertEqual(
                                hb.get("heartbeat_count")
                                if isinstance(hb, dict)
                                else None,
                                1,
                                res,
                            )
                        with self.subTest(check="consume_count"):
                            self.assertEqual(
                                delivery.consumed_calls,
                                [(SYN_BOARD, "t1", task_id, 1)],
                            )
                        with self.subTest(check="slot_contents"):
                            self.assertNotIn(
                                (SYN_BOARD, "t1", task_id, 1), delivery.slots
                            )

            # 3. H1 kanban_handoff and kanban_ack during wait (held & unheld) + preserve H1 authority with activity_tools=False.
            for mode in ("held", "unheld"):
                for mutation in ("switch_tenant", "control_h1_activity_false"):
                    with self.subTest(op="handoff", mode=mode, mutation=mutation):
                        db_path = self._db_path(f"w4_wait_h1send_{mode}_{mutation}.sqlite3")
                        store = _WaitHookStore(db_path)
                        self._stores.append(store)
                        svc = handoff.OfflineHandoffService(
                            store, handoff.SyntheticClock(clock_ts)
                        )
                        task_id = "t_e4000003"
                        store.sync_task_state(
                            SYN_BOARD, "t1", task_id, 1, "owner-a", "running", "manual:prior-claim", None
                        )
                        before_db = self._capture_db_state(db_path)
                        cur_tenant = ["t1"]

                        res, in_txn_obs, _opens = _run_with_wait(
                            mode=mode,
                            profile="owner-a",
                            db_path=db_path,
                            held_store=store,
                            held_svc=svc,
                            policy_fn=lambda: _make_policy(
                                t1_activity=False, t2_activity=False
                            ),
                            revalidator_inner=lambda b, t, tid, _ten=cur_tenant: _make_snap(
                                tid, tenant=_ten[0]
                            ),
                            mutate_during_wait=(
                                (lambda _ten=cur_tenant: _ten.__setitem__(0, "t2"))
                                if mutation == "switch_tenant"
                                else None
                            ),
                            tool_name="kanban_handoff",
                            payload={
                                "board": SYN_BOARD,
                                "task_id": task_id,
                                "run_id": 1,
                                "request_id": f"req-w4-{mode}-{mutation}",
                                "recipient": "recip-a",
                                "report": "intermediate",
                                "summary": "H1 wait check",
                                "completed": "step 1",
                                "remaining": "step 2",
                                "next_action": "ack",
                            },
                        )
                        with self.subTest(check="worker_txn"):
                            self.assertTrue(any(in_txn_obs), in_txn_obs)
                        if mutation == "switch_tenant":
                            with self.subTest(check="ok"):
                                self.assertIs(res.get("ok"), False, res)
                            with self.subTest(check="reason"):
                                self.assertEqual(
                                    res.get("code"), "scope_mismatch", res
                                )
                            with self.subTest(check="persisted_state"):
                                self.assertEqual(
                                    self._capture_db_state(db_path), before_db
                                )
                        else:
                            with self.subTest(check="ok"):
                                self.assertIs(res.get("ok"), True, res)
                            with self.subTest(check="control_effects"):
                                persistence = res.get("persistence")
                                self.assertIs(
                                    persistence.get("persisted")
                                    if isinstance(persistence, dict)
                                    else None,
                                    True,
                                    res,
                                )

                for mutation in ("switch_tenant", "revoke_board_scope", "control_h1_activity_false"):
                    with self.subTest(op="ack", mode=mode, mutation=mutation):
                        db_path = self._db_path(f"w4_wait_h1ack_{mode}_{mutation}.sqlite3")
                        store = _WaitHookStore(db_path)
                        self._stores.append(store)
                        svc = handoff.OfflineHandoffService(
                            store, handoff.SyntheticClock(clock_ts)
                        )
                        task_id = "t_e4000004"
                        store.sync_task_state(
                            SYN_BOARD, "t1", task_id, 1, "owner-a", "running", "manual:owner-a", None
                        )
                        seeded_h1 = svc.create_handoff(
                            self._make_principal(
                                "owner-a",
                                board_id=SYN_BOARD,
                                tenant_id="t1",
                                task_id=task_id,
                            ),
                            {
                                "request_id": f"req-ack-seed-{mode}-{mutation}",
                                "recipient_id": "recip-a",
                                "report_kind": "intermediate",
                                "summary": "seeded for wait ack",
                                "completed": "a",
                                "remaining": "b",
                                "next_action": "ack",
                            },
                        )
                        before_db = self._capture_db_state(db_path)
                        cur_tenant = ["t1"]
                        cur_include_t1 = [True]

                        def _mutate_ack(_m=mutation, _ten=cur_tenant, _inc=cur_include_t1):
                            if _m == "switch_tenant":
                                _ten[0] = "t2"
                            elif _m == "revoke_board_scope":
                                _inc[0] = False

                        res, in_txn_obs, open_calls = _run_with_wait(
                            mode=mode,
                            profile="recip-a",
                            db_path=db_path,
                            held_store=store,
                            held_svc=svc,
                            policy_fn=lambda _inc=cur_include_t1: _make_policy(
                                t1_activity=False,
                                t2_activity=False,
                                include_t1=_inc[0],
                            ),
                            revalidator_inner=lambda b, t, tid, _ten=cur_tenant: _make_snap(
                                tid, tenant=_ten[0]
                            ),
                            mutate_during_wait=(
                                _mutate_ack if mutation != "control_h1_activity_false" else None
                            ),
                            tool_name="kanban_ack",
                            payload={
                                "board": SYN_BOARD,
                                "task_id": task_id,
                                "run_id": 1,
                                "handoff_id": seeded_h1.handoff_id,
                            },
                        )
                        with self.subTest(check="worker_txn"):
                            self.assertTrue(any(in_txn_obs), in_txn_obs)
                        if mode == "unheld":
                            with self.subTest(check="open_telemetry"):
                                self.assertEqual(
                                    open_calls,
                                    1,
                                    f"Unheld ack must execute in one store open ({mutation})",
                                )
                        if mutation == "switch_tenant":
                            with self.subTest(check="ok"):
                                self.assertIs(res.get("ok"), False, res)
                            with self.subTest(check="reason"):
                                self.assertEqual(
                                    res.get("code"), "scope_mismatch", res
                                )
                            with self.subTest(check="persisted_state"):
                                self.assertEqual(
                                    self._capture_db_state(db_path), before_db
                                )
                        elif mutation == "revoke_board_scope":
                            with self.subTest(check="ok"):
                                self.assertIs(res.get("ok"), False, res)
                            with self.subTest(check="reason"):
                                self.assertEqual(
                                    res.get("code"), "unqualified_binding", res
                                )
                            with self.subTest(check="persisted_state"):
                                self.assertEqual(
                                    self._capture_db_state(db_path), before_db
                                )
                        else:
                            with self.subTest(check="ok"):
                                self.assertIs(res.get("ok"), True, res)
                            with self.subTest(check="control_effects"):
                                ack = res.get("ack")
                                ack_dict = ack if isinstance(ack, dict) else {}
                                with self.subTest(field="acked"):
                                    self.assertIs(ack_dict.get("acked"), True, res)
                                with self.subTest(field="acked_by"):
                                    self.assertEqual(
                                        ack_dict.get("acked_by"), "recip-a", res
                                    )

    def test_w6_01_3a_attempt_bound_outcomes_sent_unsent_ambiguous_inflight_and_mismatch(
        self,
    ) -> None:
        """3A: producer-bound sent counted once/no resend, proven unsent retry with caps/cooldown/idempotency, ambiguous & old in_flight held across restart, mismatched attempt unusable."""
        import inspect

        import handoff
        import watchdog

        has_grants = "grants" in inspect.signature(handoff.PrincipalContext).parameters

        def _ctx(
            principal_id: str,
            *,
            board_id: str = SYN_BOARD,
            tenant_id: str = SYN_TENANT,
            task_id: str = SYN_TASK_PROG,
            manual_run_id: int = 1,
        ) -> handoff.PrincipalContext:
            scope = handoff.Scope(
                board_id=board_id,
                tenant_id=tenant_id,
                task_id=task_id,
                manual_run_id=manual_run_id,
            )
            if has_grants:
                grants = frozenset(
                    {
                        getattr(handoff, "GRANT_HANDOFF_SEND", "handoff:send"),
                        getattr(handoff, "GRANT_HANDOFF_ACK", "handoff:ack"),
                        getattr(handoff, "GRANT_REMINDER_SCAN", "handoff:reminder_scan"),
                    }
                )
                return handoff.PrincipalContext(
                    principal_id=principal_id, scope=scope, grants=grants
                )
            return handoff.PrincipalContext(principal_id=principal_id, scope=scope)

        def _make_narrow_rt(clock_obj: handoff.SyntheticClock, sink):
            class _NarrowRt:
                has_delivery_sink = True

                def read_clock(self) -> float:
                    return float(clock_obj.now())

                def check_dispatcher_guard(self) -> tuple[bool, str]:
                    return (True, "ok")

                def resolve_verified_route(
                    self,
                    *,
                    expected_assignee: str,
                    board_identity: str,
                    tenant: str | None,
                    task_id: str,
                    run_id: int,
                ):
                    return (
                        watchdog.VerifiedAssigneeRoute(
                            assignee_id=expected_assignee,
                            route_id="self",
                            channel="inject",
                            authority_verified=True,
                        ),
                        "ok",
                    )

                def deliver(self, req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
                    return sink(req)

            return _NarrowRt()

        # Subtest 1: Producer-bound SENT persisted across crash before record_attempt_result -> counted once, no resend.
        with self.subTest(case="producer_bound_sent_counted_once_no_resend"):
            db_path = self._db_path("w6_3a_sent_crash.sqlite3")
            clock = handoff.SyntheticClock(1_700_400_000)
            store1 = self._open_store(db_path)
            store1.seed_task(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                current_manual_run_id=1,
                owner_id=SYN_OWNER,
                status="running",
                claim_token="manual:syn-owner",
                eligible_recipients=(SYN_RECIPIENT,),
            )
            svc1 = handoff.OfflineHandoffService(store1, clock)
            owner_ctx = _ctx(SYN_OWNER)
            created = svc1._create_handoff_immediate_route_unavailable(
                owner_ctx,
                {
                    "request_id": "req-w6-sent",
                    "recipient_id": SYN_RECIPIENT,
                    "report_kind": "decision",
                    "summary": "need ack",
                    "completed": "step 1",
                    "remaining": "step 2",
                    "next_action": "ack",
                },
            )
            hid = created.handoff_id
            # Deliver attempt #2 normally to reach 2 attempts, then crash on attempt #3 AFTER producer accepts.
            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS)
            sent_reqs: list[watchdog.DeliveryRequest] = []

            def _accept_sink(req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
                sent_reqs.append(req)
                return watchdog.DeliveryOutcome(
                    status="accepted",
                    receipt_id="r" * 64,
                    send_nonce=req.send_nonce,
                    proven_non_send=False,
                    reason="ok",
                    live_receipt=True,
                )

            coord1 = watchdog.H1Coordinator()
            rt1 = watchdog.OfflineH1Runtime(
                service=svc1, principal_resolver=lambda: owner_ctx
            )
            scan2 = coord1.scan_h1_once(
                _make_narrow_rt(clock, _accept_sink),
                h1_runtime_provider=lambda: (rt1,),
            )
            self.assertTrue(scan2["ok"] and len(sent_reqs) == 1, scan2)
            self.assertEqual(store1.list_attempts(hid)[-1].status, "delivered_unacked")

            # Attempt #3: producer delivers & accepts, then record_attempt_result crashes before updating sender_retry_attempts.
            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS)
            orig_record = svc1.record_attempt_result

            def _crashing_record(*a, **kw):
                raise RuntimeError("simulated crash before record_attempt_result")

            svc1.record_attempt_result = _crashing_record  # type: ignore[method-assign]
            try:
                coord1.scan_h1_once(
                    _make_narrow_rt(clock, _accept_sink),
                    h1_runtime_provider=lambda: (rt1,),
                )
            finally:
                svc1.record_attempt_result = orig_record  # type: ignore[method-assign]
            self.assertEqual(len(sent_reqs), 2)
            self.assertEqual(store1.list_attempts(hid)[-1].status, "in_flight")
            store1.close()

            # Reopen fresh store + service + coordinator after restart: attempt #3 reconciles to delivered_unacked (counted once) and cap blocks resend.
            store2 = self._open_store(db_path)
            svc2 = handoff.OfflineHandoffService(store2, clock)
            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS + 100)
            coord2 = watchdog.H1Coordinator()
            rt2 = watchdog.OfflineH1Runtime(
                service=svc2, principal_resolver=lambda: owner_ctx
            )
            scan_after = coord2.scan_h1_once(
                _make_narrow_rt(clock, _accept_sink),
                h1_runtime_provider=lambda: (rt2,),
            )
            attempts_after = store2.list_attempts(hid)
            self.assertEqual(len(sent_reqs), 2, "Sent attempt #3 must never be resent")
            self.assertEqual(len(attempts_after), 3)
            self.assertEqual(
                attempts_after[2].status,
                "delivered_unacked",
                f"Producer-bound sent attempt must reconcile to delivered_unacked: {attempts_after!r}",
            )
            self.assertEqual(scan_after["admitted"], [])
            self.assertEqual(scan_after["decisions"][hid]["reason"], "attempt_cap")

        # Subtest 2: Proven UNSENT persisted across crash -> retries subject to cooldown, cap, and idempotency.
        with self.subTest(case="proven_unsent_retries_with_cooldown_cap_idempotency"):
            db_path = self._db_path("w6_3a_unsent_crash.sqlite3")
            clock = handoff.SyntheticClock(1_700_410_000)
            store1 = self._open_store(db_path)
            store1.seed_task(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                current_manual_run_id=1,
                owner_id=SYN_OWNER,
                status="running",
                claim_token="manual:syn-owner",
                eligible_recipients=(SYN_RECIPIENT,),
            )
            svc1 = handoff.OfflineHandoffService(store1, clock)
            owner_ctx = _ctx(SYN_OWNER)
            payload = {
                "request_id": "req-w6-unsent",
                "recipient_id": SYN_RECIPIENT,
                "report_kind": "decision",
                "summary": "unsent retry test",
                "completed": "step 1",
                "remaining": "step 2",
                "next_action": "ack",
            }
            created = svc1._create_handoff_immediate_route_unavailable(owner_ctx, payload)
            hid = created.handoff_id
            # Idempotent replay creates no new attempt.
            replayed = svc1._create_handoff_immediate_route_unavailable(owner_ctx, payload)
            self.assertTrue(replayed.replayed)
            self.assertFalse(replayed.notification.admitted)
            self.assertEqual(replayed.notification.reason, "idempotent_replay")
            self.assertEqual(len(store1.list_attempts(hid)), 1)

            # Attempt #2: producer proves unsent (proven_non_send=True), then crashes before record_attempt_result.
            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS)
            unsent_reqs: list[watchdog.DeliveryRequest] = []

            def _unsent_then_accept(req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
                unsent_reqs.append(req)
                if len(unsent_reqs) == 1:
                    return watchdog.DeliveryOutcome(
                        status="transient_non_send",
                        proven_non_send=True,
                        reason="gateway_injection_unavailable",
                        live_receipt=False,
                    )
                return watchdog.DeliveryOutcome(
                    status="accepted",
                    receipt_id="c" * 64,
                    send_nonce=req.send_nonce,
                    proven_non_send=False,
                    reason="ok",
                    live_receipt=True,
                )

            coord1 = watchdog.H1Coordinator()
            rt1 = watchdog.OfflineH1Runtime(
                service=svc1, principal_resolver=lambda: owner_ctx
            )
            orig_record = svc1.record_attempt_result
            svc1.record_attempt_result = lambda *a, **kw: (_ for _ in ()).throw(  # type: ignore[method-assign]
                RuntimeError("simulated crash")
            )
            try:
                coord1.scan_h1_once(
                    _make_narrow_rt(clock, _unsent_then_accept),
                    h1_runtime_provider=lambda: (rt1,),
                )
            finally:
                svc1.record_attempt_result = orig_record  # type: ignore[method-assign]
            self.assertEqual(len(unsent_reqs), 1)
            self.assertEqual(store1.list_attempts(hid)[-1].status, "in_flight")
            store1.close()

            # Reopen fresh instances: at +899s cooldown still blocks after reconciling attempt #2 -> failed.
            store2 = self._open_store(db_path)
            svc2 = handoff.OfflineHandoffService(store2, clock)
            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS - 1)
            cool_dec = svc2.admit_reminder(owner_ctx, hid)
            self.assertFalse(cool_dec.admitted)
            self.assertEqual(
                cool_dec.reason,
                "cooldown",
                f"Proven unsent attempt must reconcile to failed and obey cooldown: {cool_dec!r}",
            )
            self.assertEqual(store2.list_attempts(hid)[1].status, "failed")

            # At +900s exact boundary: retry attempt #3 is admitted and delivered; cap blocks #4.
            clock.advance(1)
            coord2 = watchdog.H1Coordinator()
            rt2 = watchdog.OfflineH1Runtime(
                service=svc2, principal_resolver=lambda: owner_ctx
            )
            scan3 = coord2.scan_h1_once(
                _make_narrow_rt(clock, _unsent_then_accept),
                h1_runtime_provider=lambda: (rt2,),
            )
            self.assertTrue(scan3["ok"] and len(unsent_reqs) == 2, scan3)
            self.assertEqual(len(store2.list_attempts(hid)), 3)
            self.assertEqual(store2.list_attempts(hid)[2].status, "delivered_unacked")

            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS + 100)
            cap_dec = svc2.admit_reminder(owner_ctx, hid)
            self.assertFalse(cap_dec.admitted)
            self.assertEqual(cap_dec.reason, "attempt_cap")

        # Subtest 3: Ambiguous (unknown) AND old in_flight stay HELD across restart; never infer unsent from absence/time.
        with self.subTest(case="ambiguous_and_old_inflight_held_across_restart"):
            db_path = self._db_path("w6_3a_held_restart.sqlite3")
            clock = handoff.SyntheticClock(1_700_420_000)
            store1 = self._open_store(db_path)
            store1.seed_task(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                current_manual_run_id=1,
                owner_id=SYN_OWNER,
                status="running",
                claim_token="manual:syn-owner",
                eligible_recipients=(SYN_RECIPIENT,),
            )
            svc1 = handoff.OfflineHandoffService(store1, clock)
            owner_ctx = _ctx(SYN_OWNER)

            # H1: recorded as ambiguous 'unknown'.
            h_unk = svc1.create_handoff(
                owner_ctx,
                {
                    "request_id": "req-w6-unk",
                    "recipient_id": SYN_RECIPIENT,
                    "report_kind": "problem",
                    "summary": "ambiguous outcome test",
                    "completed": "a",
                    "remaining": "b",
                    "next_action": "ack",
                },
            )
            assert h_unk.notification.attempt_id is not None
            svc1.record_attempt_result(
                owner_ctx,
                handoff_id=h_unk.handoff_id,
                attempt_id=h_unk.notification.attempt_id,
                outcome="unknown",
                detail="local_receipt_timeout",
            )

            # H2: old in_flight with NO persisted producer outcome (crash mid-flight).
            h_old = svc1.create_handoff(
                owner_ctx,
                {
                    "request_id": "req-w6-old-inflight",
                    "recipient_id": SYN_RECIPIENT,
                    "report_kind": "problem",
                    "summary": "old inflight test",
                    "completed": "a",
                    "remaining": "b",
                    "next_action": "ack",
                },
            )
            store1.close()

            # Reopen fresh store + service and advance clock well past cooldown (10,000s).
            store2 = self._open_store(db_path)
            svc2 = handoff.OfflineHandoffService(store2, clock)
            clock.advance(10_000)

            dec_unk = svc2.admit_reminder(owner_ctx, h_unk.handoff_id)
            self.assertFalse(
                dec_unk.admitted,
                f"Ambiguous unknown attempt must stay held across restart: {dec_unk!r}",
            )
            self.assertEqual(dec_unk.reason, "unresolved_unknown")
            self.assertEqual(len(store2.list_attempts(h_unk.handoff_id)), 1)

            dec_old = svc2.admit_reminder(owner_ctx, h_old.handoff_id)
            self.assertFalse(dec_old.admitted)
            self.assertEqual(dec_old.reason, "in_flight")
            self.assertEqual(len(store2.list_attempts(h_old.handoff_id)), 1)

            scan = svc2.scan_reminders(owner_ctx)
            self.assertTrue(scan.scanned)
            self.assertEqual(scan.admitted, ())
            self.assertEqual(scan.decisions[h_unk.handoff_id].reason, "unresolved_unknown")
            self.assertEqual(scan.decisions[h_old.handoff_id].reason, "in_flight")
            self.assertEqual(len(store2.list_attempts(h_unk.handoff_id)), 1)
            self.assertEqual(len(store2.list_attempts(h_old.handoff_id)), 1)

        # Subtest 4: Mismatched attempt outcome (wrong attempt_id, attempt_number, handoff_id, or scope) is unusable.
        with self.subTest(case="mismatched_attempt_unusable"):
            db_path = self._db_path("w6_3a_mismatch.sqlite3")
            clock = handoff.SyntheticClock(1_700_430_000)
            store1 = self._open_store(db_path)
            store1.seed_task(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                current_manual_run_id=1,
                owner_id=SYN_OWNER,
                status="running",
                claim_token="manual:syn-owner",
                eligible_recipients=(SYN_RECIPIENT,),
            )
            svc1 = handoff.OfflineHandoffService(store1, clock)
            owner_ctx = _ctx(SYN_OWNER)
            h1 = svc1.create_handoff(
                owner_ctx,
                {
                    "request_id": "req-w6-mm-1",
                    "recipient_id": SYN_RECIPIENT,
                    "report_kind": "intermediate",
                    "summary": "mismatch target 1",
                    "completed": "a",
                    "remaining": "b",
                    "next_action": "ack",
                },
            )
            h2 = svc1.create_handoff(
                owner_ctx,
                {
                    "request_id": "req-w6-mm-2",
                    "recipient_id": SYN_RECIPIENT,
                    "report_kind": "intermediate",
                    "summary": "mismatch target 2",
                    "completed": "a",
                    "remaining": "b",
                    "next_action": "ack",
                },
            )
            assert h1.notification.attempt_id is not None
            assert h2.notification.attempt_id is not None

            # Cross-handoff attempt_id and mismatched attempt_number rejected by record_attempt_result.
            with self.assertRaises(handoff.ValidationError):
                svc1.record_attempt_result(
                    owner_ctx,
                    handoff_id=h1.handoff_id,
                    attempt_id=h2.notification.attempt_id,
                    outcome="failed",
                    detail="wrong_handoff",
                )
            with self.assertRaises(handoff.ValidationError):
                svc1.record_attempt_result(
                    owner_ctx,
                    handoff_id=h1.handoff_id,
                    attempt_id=h1.notification.attempt_id,
                    outcome="failed",
                    detail="wrong_attempt_number",
                    attempt_number=2,
                )

            # Persist mismatched producer outcomes (wrong attempt_id, wrong attempt_number, wrong handoff_id, wrong run_id, wrong tenant_id)
            # and verify none of them can unblock h1's in_flight attempt #1.
            self.assertTrue(
                hasattr(store1, "record_producer_attempt_outcome"),
                "SQLiteHandoffStore must persist attempt-bound producer outcomes",
            )
            for mm_ten, mm_hid, mm_aid, mm_num, mm_run in (
                (SYN_TENANT, h1.handoff_id, h1.notification.attempt_id + 999, 1, 1),
                (SYN_TENANT, h1.handoff_id, h1.notification.attempt_id, 2, 1),
                (SYN_TENANT, h2.handoff_id, h1.notification.attempt_id, 1, 1),
                (SYN_TENANT, h1.handoff_id, h1.notification.attempt_id, 1, 2),
                ("other-tenant", h1.handoff_id, h1.notification.attempt_id, 1, 1),
            ):
                store1.record_producer_attempt_outcome(
                    board_id=SYN_BOARD,
                    tenant_id=mm_ten,
                    task_id=SYN_TASK_PROG,
                    manual_run_id=mm_run,
                    handoff_id=mm_hid,
                    attempt_id=mm_aid,
                    attempt_number=mm_num,
                    outcome="failed",
                    proven_non_send=True,
                    recorded_at=clock.now(),
                    detail="mismatched",
                )
            store1.close()

            store2 = self._open_store(db_path)
            svc2 = handoff.OfflineHandoffService(store2, clock)
            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS + 500)
            dec_mm = svc2.admit_reminder(owner_ctx, h1.handoff_id)
            self.assertFalse(dec_mm.admitted)
            self.assertEqual(dec_mm.reason, "in_flight")
            self.assertEqual(store2.list_attempts(h1.handoff_id)[0].status, "in_flight")

        # Subtest 5: Pre-3A legacy activity.db (without sender_attempt_outcomes table) migrates cleanly and keeps legacy in_flight held.
        with self.subTest(case="legacy_pre_3a_db_migrates_and_holds_inflight"):
            db_path = self._db_path("w6_3a_legacy_db.sqlite3")
            clock = handoff.SyntheticClock(1_700_432_000)
            store1 = self._open_store(db_path)
            store1.seed_task(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                current_manual_run_id=1,
                owner_id=SYN_OWNER,
                status="running",
                claim_token="manual:syn-owner",
            )
            svc1 = handoff.OfflineHandoffService(store1, clock)
            owner_ctx = _ctx(SYN_OWNER)
            h_leg = svc1.create_handoff(
                owner_ctx,
                {
                    "request_id": "req-w6-legacy-inflight",
                    "recipient_id": SYN_RECIPIENT,
                    "report_kind": "problem",
                    "summary": "legacy pre-3A in_flight",
                    "completed": "a",
                    "remaining": "b",
                    "next_action": "ack",
                },
            )
            store1.close()

            with contextlib.closing(sqlite3.connect(db_path)) as raw_conn:
                raw_conn.execute("DROP TABLE sender_attempt_outcomes")
                raw_conn.commit()

            store2 = self._open_store(db_path)
            svc2 = handoff.OfflineHandoffService(store2, clock)
            clock.advance(10_000)
            dec_leg = svc2.admit_reminder(owner_ctx, h_leg.handoff_id)
            self.assertFalse(dec_leg.admitted)
            self.assertEqual(dec_leg.reason, "in_flight")
            self.assertEqual(len(store2.list_attempts(h_leg.handoff_id)), 1)

        # Subtest 6: HostDelivery producer path persists proven non-send and unknown directly to activity.db across crash & reopen.
        with self._load_host_modules() as (_hs, _hb, host_policy, host_delivery, _hdrv):
            class _FakeDeliverCtx:
                def __init__(self, *, injection_allowed: bool, inject_behavior: str) -> None:
                    self.profile_name = "recip-a"
                    self._injection_allowed = injection_allowed
                    self._inject_behavior = inject_behavior

                def sdk_profiles(self):
                    return (("recip-a",), "recip-a")

                def process_role(self):
                    return "gateway"

                def _gateway_injection_allowed(self) -> bool:
                    return self._injection_allowed

                def inject_message(self, payload: str, *, origin: dict[str, object]) -> bool:
                    del payload, origin
                    if self._inject_behavior == "raise":
                        raise RuntimeError("simulated inject crash")
                    return False

            class _TempBoardStore:
                def __init__(self, st: handoff.SQLiteHandoffStore) -> None:
                    self.activity_store = st

                def close(self) -> None:
                    self.activity_store.close()

            sd_cfg = host_policy.SelfDeliveryConfig(
                origin={"platform": "slack", "chat_id": "C09W6HD", "profile": "recip-a"},
                platform="slack",
                chat_id="C09W6HD",
                profile="recip-a",
            )
            for hd_case, allow_inj, behavior, expect_retry, expect_status, expect_reason in (
                ("refuse_consent", False, "false", True, "failed", "reminder_admitted"),
                ("transient_false", True, "false", True, "failed", "reminder_admitted"),
                ("inject_exception", True, "raise", False, "unknown", "unresolved_unknown"),
            ):
                with self.subTest(host_delivery_producer=hd_case):
                    db_path = self._db_path(f"w6_3a_hd_{hd_case}.sqlite3")
                    clock = handoff.SyntheticClock(1_700_435_000)
                    store1 = self._open_store(db_path)
                    store1.seed_task(
                        board_id=SYN_BOARD,
                        tenant_id=SYN_TENANT,
                        task_id=SYN_TASK_PROG,
                        current_manual_run_id=1,
                        owner_id=SYN_OWNER,
                        status="running",
                        claim_token="manual:syn-owner",
                    )
                    svc1 = handoff.OfflineHandoffService(store1, clock)
                    owner_ctx = _ctx(SYN_OWNER)
                    created = svc1.create_handoff(
                        owner_ctx,
                        {
                            "request_id": f"req-w6-hd-{hd_case}",
                            "recipient_id": "recip-a",
                            "report_kind": "decision",
                            "summary": f"host_delivery producer {hd_case}",
                            "completed": "a",
                            "remaining": "b",
                            "next_action": "ack",
                        },
                    )
                    hid = created.handoff_id
                    att1_id = created.notification.attempt_id
                    assert att1_id is not None

                    fake_ctx = _FakeDeliverCtx(
                        injection_allowed=allow_inj, inject_behavior=behavior
                    )
                    scope = host_policy.PluginScope.capture_at_register(fake_ctx)
                    hd_obj = host_delivery.HostDelivery(
                        scope=scope,
                        self_delivery=sd_cfg,
                        clock=clock.now,
                        scope_checker=lambda s, **kw: host_policy.ScopeCheckResult(
                            ok=True, reason="ok", owner="recip-a"
                        ),
                        open_board_store=lambda slug, **kw: _TempBoardStore(
                            handoff.SQLiteHandoffStore(db_path)
                        ),
                    )
                    hd_obj.deliver(
                        watchdog.DeliveryRequest(
                            kind="h1_reminder",
                            board_identity=SYN_BOARD,
                            tenant=SYN_TENANT,
                            task_id=SYN_TASK_PROG,
                            run_id=1,
                            recipient_id="recip-a",
                            route=watchdog.VerifiedAssigneeRoute(
                                assignee_id="recip-a",
                                route_id="self",
                                channel="inject",
                                authority_verified=True,
                            ),
                            prompt="ignored",
                            send_nonce="d" * 32,
                            handoff_id=hid,
                            attempt_id=att1_id,
                            attempt_number=1,
                            attempt_kind="immediate",
                        )
                    )
                    # Crash before record_attempt_result: sender_retry_attempts still in_flight.
                    self.assertEqual(store1.list_attempts(hid)[0].status, "in_flight")
                    store1.close()

                    store2 = self._open_store(db_path)
                    svc2 = handoff.OfflineHandoffService(store2, clock)
                    clock.advance(handoff.REMINDER_COOLDOWN_SECONDS)
                    dec = svc2.admit_reminder(owner_ctx, hid)
                    self.assertEqual(dec.admitted, expect_retry, dec)
                    self.assertEqual(dec.reason, expect_reason, dec)
                    attempts_after = store2.list_attempts(hid)
                    self.assertEqual(attempts_after[0].status, expect_status)
                    self.assertEqual(len(attempts_after), 2 if expect_retry else 1)

    def test_w6_02_legacy_authorless_progress_text_and_map_reopen_a_a_b_b_a(
        self,
    ) -> None:
        """Legacy: preserve old authorless text/map rows; reopen A,A,B,B,A accepts once per author and retains legacy rows."""
        import inspect

        import card_predicate
        import handoff
        import watchdog

        has_grants = "grants" in inspect.signature(handoff.PrincipalContext).parameters

        def _prog_ctx(principal_id: str) -> handoff.PrincipalContext:
            scope = handoff.Scope(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                manual_run_id=1,
            )
            if has_grants:
                return handoff.PrincipalContext(
                    principal_id=principal_id,
                    scope=scope,
                    grants=frozenset(
                        {getattr(handoff, "GRANT_PROGRESS_WRITE", "task:progress")}
                    ),
                )
            return handoff.PrincipalContext(principal_id=principal_id, scope=scope)

        def _sync_owner(st: handoff.SQLiteHandoffStore, owner_id: str, claim: str) -> None:
            sig = inspect.signature(st.sync_task_state)
            if "h1_recipients" in sig.parameters:
                st.sync_task_state(
                    SYN_BOARD, SYN_TENANT, SYN_TASK_PROG, 1, owner_id, "running", claim, None, ()
                )
            else:
                st.sync_task_state(
                    SYN_BOARD, SYN_TENANT, SYN_TASK_PROG, 1, owner_id, "running", claim, None
                )

        cases = (
            (
                "text",
                "legacy verified build artifact",
                "  Legacy   Verified Build Artifact ",
            ),
            (
                "map",
                {"step": "build", "count": 2, "ok": True},
                {"ok": True, "count": 2, "step": "build"},
            ),
        )
        for kind, ev_exact, ev_equiv in cases:
            with self.subTest(legacy_kind=kind):
                db_path = self._db_path(f"w6_legacy_{kind}.sqlite3")
                run_started = 1_700_440_000
                t_legacy = run_started + 100
                store0 = self._open_store(db_path)
                store0.seed_task(
                    board_id=SYN_BOARD,
                    tenant_id=SYN_TENANT,
                    task_id=SYN_TASK_PROG,
                    current_manual_run_id=1,
                    owner_id=SYN_OWNER,
                    status="running",
                    claim_token=f"manual:{SYN_OWNER}",
                )
                legacy_digest = handoff._validate_evidence(ev_exact)
                with store0.transaction(write=True) as cur:
                    cur.execute(
                        """
                        INSERT INTO task_progress_evidence (
                            board_id, tenant_id, task_id, manual_run_id,
                            evidence_digest, recorded_at
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (SYN_BOARD, SYN_TENANT, SYN_TASK_PROG, 1, legacy_digest, t_legacy),
                    )
                    cur.execute(
                        """
                        UPDATE task_state
                        SET progress_seq = 1, last_progress_at = ?
                        WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                        """,
                        (t_legacy, SYN_BOARD, SYN_TENANT, SYN_TASK_PROG),
                    )
                store0.close()

                # Reopen fresh store + service after migration and execute A, A, B, B, A.
                t_a1 = run_started + 1200
                clock = handoff.SyntheticClock(t_a1)
                store1 = self._open_store(db_path)
                svc1 = handoff.OfflineHandoffService(store1, clock)
                ctx_a = _prog_ctx(SYN_OWNER)
                ctx_b = _prog_ctx(SYN_OTHER)

                # 1. First A after migration: accepted once, seq 1->2, last_progress_at=t_a1 (stale timer refreshes once).
                r_a1 = svc1.record_progress(ctx_a, evidence=ev_exact)
                self.assertTrue(r_a1.advanced)
                self.assertFalse(r_a1.duplicate)
                self.assertEqual(r_a1.progress_seq, 2)
                self.assertEqual(r_a1.last_progress_at, t_a1)
                self.assertEqual(r_a1.evidence_digest, legacy_digest)

                # Verify stale timer refreshed once at t_a1.
                snap_a = card_predicate.CardSnapshot(
                    board_identity=SYN_BOARD,
                    tenant=SYN_TENANT,
                    task=card_predicate.TaskRow(
                        id=SYN_TASK_PROG,
                        status="running",
                        assignee=SYN_OWNER,
                        tenant=SYN_TENANT,
                        current_run_id=1,
                        claim_lock=f"manual:{SYN_OWNER}",
                    ),
                    runs=(
                        card_predicate.RunRow(
                            id=1,
                            task_id=SYN_TASK_PROG,
                            status="running",
                            profile=SYN_OWNER,
                            claim_lock=f"manual:{SYN_OWNER}",
                            started_at=run_started,
                        ),
                    ),
                )
                dec_a = watchdog.evaluate_card_with_activity(
                    snap_a,
                    now_ts=t_a1 + 400,
                    approved_scopes=(
                        card_predicate.ApprovedBoardScope(SYN_BOARD, SYN_TENANT),
                    ),
                    h1_runtimes=(
                        watchdog.OfflineH1Runtime(
                            service=svc1, principal_resolver=lambda: None
                        ),
                    ),
                )
                self.assertFalse(dec_a.eligible)
                self.assertEqual(dec_a.reason, "healthy_within_threshold")
                self.assertEqual(dec_a.anchor_ts, t_a1)

                # 2. Second A (equivalent/identical): duplicate, seq stays 2, time stays t_a1.
                clock.advance(50)
                r_a2 = svc1.record_progress(ctx_a, evidence=ev_equiv)
                self.assertFalse(r_a2.advanced)
                self.assertTrue(r_a2.duplicate)
                self.assertEqual(r_a2.progress_seq, 2)
                self.assertEqual(r_a2.last_progress_at, t_a1)
                store1.close()

                # Reopen fresh store + reassign to B.
                store2 = self._open_store(db_path)
                svc2 = handoff.OfflineHandoffService(store2, clock)
                _sync_owner(store2, SYN_OTHER, f"manual:{SYN_OTHER}")

                # 3. First B: accepted once, seq 2->3, last_progress_at=t_b1.
                clock.advance(60)
                t_b1 = clock.now()
                r_b1 = svc2.record_progress(ctx_b, evidence=ev_exact)
                self.assertTrue(r_b1.advanced)
                self.assertFalse(r_b1.duplicate)
                self.assertEqual(r_b1.progress_seq, 3)
                self.assertEqual(r_b1.last_progress_at, t_b1)

                # 4. Second B: duplicate, seq stays 3, time stays t_b1.
                clock.advance(40)
                r_b2 = svc2.record_progress(ctx_b, evidence=ev_equiv)
                self.assertFalse(r_b2.advanced)
                self.assertTrue(r_b2.duplicate)
                self.assertEqual(r_b2.progress_seq, 3)
                self.assertEqual(r_b2.last_progress_at, t_b1)
                store2.close()

                # Reopen fresh store + reassign back to A.
                store3 = self._open_store(db_path)
                svc3 = handoff.OfflineHandoffService(store3, clock)
                _sync_owner(store3, SYN_OWNER, f"manual:{SYN_OWNER}")

                # 5. Third A: still duplicate for A, seq stays 3, last_progress_at stays None (cleared by reassignment).
                clock.advance(30)
                r_a3 = svc3.record_progress(ctx_a, evidence=ev_exact)
                self.assertFalse(r_a3.advanced)
                self.assertTrue(r_a3.duplicate)
                self.assertEqual(r_a3.progress_seq, 3)
                self.assertIsNone(r_a3.last_progress_at)

                # Legacy authorless row MUST still be retained in task_progress_evidence alongside A & B rows.
                with store3.transaction(write=False) as cur:
                    rows = cur.execute(
                        """
                        SELECT evidence_digest, recorded_at
                        FROM task_progress_evidence
                        WHERE board_id = ? AND tenant_id = ? AND task_id = ? AND manual_run_id = 1
                        """,
                        (SYN_BOARD, SYN_TENANT, SYN_TASK_PROG),
                    ).fetchall()
                row_map = {r["evidence_digest"]: r["recorded_at"] for r in rows}
                self.assertEqual(row_map.get(legacy_digest), t_legacy)
                self.assertEqual(
                    row_map.get(
                        handoff._compute_progress_dedup_key(SYN_OWNER, legacy_digest)
                    ),
                    t_a1,
                )
                self.assertEqual(
                    row_map.get(
                        handoff._compute_progress_dedup_key(SYN_OTHER, legacy_digest)
                    ),
                    t_b1,
                )
                self.assertEqual(len(rows), 3)

    def test_w6_03_3b_no_plugin_permissions_ordinary_delivery_ack_host_denial_and_integrity(
        self,
    ) -> None:
        """3B: remove plugin permission machinery (no grants/allowlist), ordinary delivery/ACK without plugin grants, genuine host denial, wrong recipient/scope rejection with unchanged state (held & unheld), activity opt-in & integrity preserved."""
        import inspect

        import card_predicate
        import handoff
        import watchdog

        with self._load_host_modules() as (_hs, host_board, host_policy, host_delivery, host_driver):
            # 1. Plugin permission machinery removed (not allow-all stubs).
            with self.subTest(check="no_plugin_grant_machinery"):
                for attr in (
                    "GRANT_HANDOFF_SEND",
                    "GRANT_HANDOFF_ACK",
                    "GRANT_REMINDER_SCAN",
                    "GRANT_PROGRESS_WRITE",
                    "GRANT_HEARTBEAT_WRITE",
                ):
                    self.assertFalse(
                        hasattr(handoff, attr),
                        f"Plugin grant constant {attr} must be removed",
                    )
                self.assertNotIn(
                    "grants",
                    inspect.signature(handoff.PrincipalContext).parameters,
                    "PrincipalContext must not carry plugin grants",
                )

            with self.subTest(check="h1_recipients_retired_not_allowlist"):
                res_retired = host_policy.validate_policy(
                    {
                        "version": 2,
                        "boards": [
                            {
                                "board": SYN_BOARD,
                                "tenant": "t1",
                                "h1_recipients": ["recip-a"],
                                "activity_tools": False,
                            }
                        ],
                    },
                    owner="owner-a",
                )
                self.assertFalse(res_retired.ok, res_retired)
                self.assertEqual(res_retired.reason, "policy_retired_key", res_retired)

                res_clean = host_policy.validate_policy(
                    {
                        "version": 2,
                        "boards": [
                            {
                                "board": SYN_BOARD,
                                "tenant": "t1",
                                "activity_tools": False,
                            }
                        ],
                    },
                    owner="owner-a",
                )
                self.assertTrue(res_clean.ok, res_clean)
                assert res_clean.policy is not None
                self.assertFalse(hasattr(res_clean.policy.boards[0], "h1_recipients"))

            clock_ts = 1_700_450_000

            def _make_clean_policy(
                *, t1_activity: bool = True, t2_activity: bool = False
            ) -> dict[str, object]:
                return {
                    "version": 2,
                    "boards": [
                        {
                            "board": SYN_BOARD,
                            "tenant": "t1",
                            "activity_tools": t1_activity,
                        },
                        {
                            "board": SYN_BOARD,
                            "tenant": "t2",
                            "activity_tools": t2_activity,
                        },
                    ],
                }

            class _FakeCtx:
                def __init__(
                    self,
                    profile: str,
                    policy_fn,
                    *,
                    role: str = "cli",
                    injection_allowed: bool = True,
                    inject_result: bool = True,
                ) -> None:
                    self.profile_name = profile
                    self._policy_fn = policy_fn
                    self._role = role
                    self._injection_allowed = injection_allowed
                    self._inject_result = inject_result
                    self.inject_calls: list[tuple[str, dict[str, object]]] = []

                def sdk_profiles(self):
                    return ((self.profile_name,), self.profile_name)

                def process_role(self):
                    return self._role

                def get_config(self, key: str):
                    if key == "policy":
                        return self._policy_fn()
                    return None

                def _gateway_injection_allowed(self) -> bool:
                    return self._injection_allowed

                def inject_message(self, payload: str, *, origin: dict[str, object]) -> bool:
                    self.inject_calls.append((payload, dict(origin)))
                    return self._inject_result

            class _FakeBoardStore:
                def __init__(self, store_obj: handoff.SQLiteHandoffStore, *, owned: bool) -> None:
                    self.activity_store = store_obj
                    self._owned = owned
                    self._closed = False

                def check_board_identity(self) -> None:
                    return None

                def close(self) -> None:
                    self._closed = True
                    if self._owned:
                        self.activity_store.close()

            class _FakeHeld:
                def __init__(self, store_obj: handoff.SQLiteHandoffStore, svc_obj) -> None:
                    self.board_store = _FakeBoardStore(store_obj, owned=False)
                    self.board_service = svc_obj

            class _FakeEngine:
                def __init__(self, held: dict[str, object]) -> None:
                    self.stopped = False
                    self._held_boards = held

            class _FakeDelivery:
                def __init__(self) -> None:
                    self.consumed_calls: list[tuple[str, str, str, int]] = []
                    self.slots: dict[tuple[str, str, str, int], handoff.SyntheticInspection] = {}

                def consume_heartbeat_inspection(
                    self, *, board: str, tenant: str, task_id: str, run_id: int
                ):
                    self.consumed_calls.append((board, tenant, task_id, run_id))
                    return self.slots.pop((board, tenant, task_id, run_id), None)

            def _make_snap(
                task_id: str,
                *,
                tenant: str,
                assignee: str = "owner-a",
                run_id: int = 1,
            ) -> card_predicate.CardSnapshot:
                return card_predicate.CardSnapshot(
                    board_identity=SYN_BOARD,
                    tenant=tenant,
                    task=card_predicate.TaskRow(
                        id=task_id,
                        status="running",
                        assignee=assignee,
                        tenant=tenant,
                        current_run_id=run_id,
                        claim_lock=f"manual:{assignee}",
                    ),
                    runs=(
                        card_predicate.RunRow(
                            id=run_id,
                            task_id=task_id,
                            status="running",
                            profile=assignee,
                            claim_lock=f"manual:{assignee}",
                            started_at=clock_ts - 100,
                        ),
                    ),
                )

            def _build_registered(
                *,
                fake_ctx: _FakeCtx,
                revalidator,
                db_path: str,
                held: bool,
                held_store: handoff.SQLiteHandoffStore,
                held_svc: handoff.OfflineHandoffService,
                delivery: _FakeDelivery | None = None,
            ) -> _SyntheticPluginContext:
                scope = host_policy.PluginScope.capture_at_register(fake_ctx)
                engine = (
                    _FakeEngine({SYN_BOARD: _FakeHeld(held_store, held_svc)})
                    if held
                    else None
                )

                def _open_store(slug: str, **_kw):
                    return _FakeBoardStore(handoff.SQLiteHandoffStore(db_path), owned=True)

                runtime = host_driver.build_host_tool_runtime(
                    scope=scope,
                    engine=engine,
                    delivery=delivery,
                    clock=lambda: clock_ts,
                    open_board_store=_open_store,
                    snapshot_revalidator=revalidator,
                )
                self.assertIsNotNone(runtime)
                assert runtime is not None
                reg = _SyntheticPluginContext()
                watchdog.register_h1_tools(reg, offline_runtime=runtime)
                return reg

            # 2. Ordinary send/ACK without plugin grants/allowlist, wrong recipient & scope rejection with unchanged state, activity opt-in, legacy task_principals retained (held & unheld).
            for mode in ("held", "unheld"):
                with self.subTest(ordinary_and_rejections_mode=mode):
                    db_path = self._db_path(f"w6_3b_ordinary_{mode}.sqlite3")
                    store = self._open_store(db_path)
                    svc = handoff.OfflineHandoffService(
                        store, handoff.SyntheticClock(clock_ts)
                    )
                    # Pre-seed legacy task_principals rows (both non-persona legacy allowlist row and persona row) to verify NO destructive cleanup.
                    store.seed_task(
                        board_id=SYN_BOARD,
                        tenant_id="t2",
                        task_id="t_aa600002",
                        current_manual_run_id=1,
                        owner_id="owner-a",
                        status="running",
                        claim_token="manual:owner-a",
                        eligible_recipients=("legacy-recip",),
                        personas=("persona-bot",),
                    )
                    snaps = {
                        "t_aa600001": _make_snap("t_aa600001", tenant="t1"),
                        "t_aa600002": _make_snap("t_aa600002", tenant="t2"),
                    }
                    pol_fn = lambda: _make_clean_policy(t1_activity=True, t2_activity=False)
                    is_held = mode == "held"
                    delivery = _FakeDelivery()

                    ctx_owner = _FakeCtx("owner-a", pol_fn)
                    ctx_recip = _FakeCtx("recip-any", pol_fn)
                    ctx_wrong = _FakeCtx("wrong-user", pol_fn)

                    reg_owner = _build_registered(
                        fake_ctx=ctx_owner,
                        revalidator=lambda b, t, tid: snaps.get(tid),
                        db_path=db_path,
                        held=is_held,
                        held_store=store,
                        held_svc=svc,
                        delivery=delivery,
                    )
                    reg_recip = _build_registered(
                        fake_ctx=ctx_recip,
                        revalidator=lambda b, t, tid: snaps.get(tid),
                        db_path=db_path,
                        held=is_held,
                        held_store=store,
                        held_svc=svc,
                    )
                    reg_wrong = _build_registered(
                        fake_ctx=ctx_wrong,
                        revalidator=lambda b, t, tid: snaps.get(tid),
                        db_path=db_path,
                        held=is_held,
                        held_store=store,
                        held_svc=svc,
                    )

                    # Ordinary kanban_handoff to recip-any (NOT in any allowlist) succeeds even when activity_tools=False on t2.
                    res_send = reg_owner.call(
                        "kanban_handoff",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_aa600002",
                            "run_id": 1,
                            "request_id": f"req-w6-3b-{mode}",
                            "recipient": "recip-any",
                            "report": "decision",
                            "summary": "ordinary handoff without plugin allowlist",
                            "completed": "step 1",
                            "remaining": "step 2",
                            "next_action": "ack",
                        },
                    )
                    self.assertIs(res_send["ok"], True, res_send)
                    hid = res_send["persistence"]["handoff_id"]

                    # Legacy task_principals row MUST still exist untouched (no destructive cleanup).
                    with store.transaction(write=False) as cur:
                        tp_rows = cur.execute(
                            "SELECT principal_id, is_persona, is_eligible_recipient FROM task_principals WHERE board_id=? AND tenant_id='t2' AND task_id='t_aa600002' ORDER BY principal_id",
                            (SYN_BOARD,),
                        ).fetchall()
                    self.assertEqual(
                        [(r["principal_id"], r["is_persona"], r["is_eligible_recipient"]) for r in tp_rows],
                        [("legacy-recip", 0, 1), ("persona-bot", 1, 0)],
                    )

                    # Wrong recipient AND sender attempting kanban_ack must fail with unchanged durable state.
                    before_reject = self._capture_db_state(db_path)
                    res_wrong_ack = reg_wrong.call(
                        "kanban_ack",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_aa600002",
                            "run_id": 1,
                            "handoff_id": hid,
                        },
                    )
                    self.assertIs(res_wrong_ack["ok"], False, res_wrong_ack)
                    self.assertEqual(res_wrong_ack["code"], "recipient_mismatch", res_wrong_ack)
                    self.assertEqual(self._capture_db_state(db_path), before_reject)

                    res_self_ack = reg_owner.call(
                        "kanban_ack",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_aa600002",
                            "run_id": 1,
                            "handoff_id": hid,
                        },
                    )
                    self.assertIs(res_self_ack["ok"], False, res_self_ack)
                    self.assertEqual(res_self_ack["code"], "recipient_mismatch", res_self_ack)
                    self.assertEqual(self._capture_db_state(db_path), before_reject)

                    # Scope rejection (wrong run_id and wrong board) leaves durable state unchanged.
                    res_stale_run = reg_recip.call(
                        "kanban_ack",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_aa600002",
                            "run_id": 99,
                            "handoff_id": hid,
                        },
                    )
                    self.assertIs(res_stale_run["ok"], False, res_stale_run)
                    self.assertEqual(self._capture_db_state(db_path), before_reject)

                    res_bad_board = reg_recip.call(
                        "kanban_ack",
                        {
                            "board": "other-board",
                            "task_id": "t_aa600002",
                            "run_id": 1,
                            "handoff_id": hid,
                        },
                    )
                    self.assertIs(res_bad_board["ok"], False, res_bad_board)
                    self.assertEqual(self._capture_db_state(db_path), before_reject)

                    # Genuine host denial via normal entry (ambient profile mismatch -> scope_ambient_mismatch) leaves state unchanged.
                    ctx_recip.profile_name = "hijacked-ambient"
                    try:
                        res_host_deny = reg_recip.call(
                            "kanban_ack",
                            {
                                "board": SYN_BOARD,
                                "task_id": "t_aa600002",
                                "run_id": 1,
                                "handoff_id": hid,
                            },
                        )
                    finally:
                        ctx_recip.profile_name = "recip-any"
                    self.assertIs(res_host_deny["ok"], False, res_host_deny)
                    self.assertEqual(res_host_deny["code"], "unqualified_binding", res_host_deny)
                    self.assertEqual(self._capture_db_state(db_path), before_reject)

                    # Ordinary kanban_ack by designated recipient WITHOUT any plugin grant or allowlist succeeds!
                    res_ack = reg_recip.call(
                        "kanban_ack",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_aa600002",
                            "run_id": 1,
                            "handoff_id": hid,
                        },
                    )
                    self.assertIs(res_ack["ok"], True, res_ack)
                    self.assertIs(res_ack["ack"]["acked"], True)
                    self.assertEqual(res_ack["ack"]["acked_by"], "recip-any")

                    # Preserve activity opt-in: t1 (activity_tools=True) succeeds; t2 (activity_tools=False) refused with unchanged DB.
                    res_p1 = reg_owner.call(
                        "kanban_progress",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_aa600001",
                            "run_id": 1,
                            "evidence": f"t1 activity ok {mode}",
                        },
                    )
                    self.assertIs(res_p1["ok"], True, res_p1)
                    before_p2 = self._capture_db_state(db_path)
                    res_p2 = reg_owner.call(
                        "kanban_progress",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_aa600002",
                            "run_id": 1,
                            "evidence": f"t2 activity disabled {mode}",
                        },
                    )
                    self.assertIs(res_p2["ok"], False, res_p2)
                    self.assertEqual(self._capture_db_state(db_path), before_p2)

                    # Non-owner attempting kanban_handoff or kanban_progress refused with unchanged DB.
                    before_non_owner = self._capture_db_state(db_path)
                    res_no_prog = reg_wrong.call(
                        "kanban_progress",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_aa600001",
                            "run_id": 1,
                            "evidence": "non-owner attempt",
                        },
                    )
                    self.assertIs(res_no_prog["ok"], False, res_no_prog)
                    self.assertEqual(self._capture_db_state(db_path), before_non_owner)

                    # Integrity check: registered persona rejected as handoff recipient with unchanged DB.
                    res_persona = reg_owner.call(
                        "kanban_handoff",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_aa600002",
                            "run_id": 1,
                            "request_id": f"req-w6-persona-{mode}",
                            "recipient": "persona-bot",
                            "report": "intermediate",
                            "summary": "must reject persona",
                            "completed": "a",
                            "remaining": "b",
                            "next_action": "ack",
                        },
                    )
                    self.assertIs(res_persona["ok"], False, res_persona)
                    self.assertEqual(res_persona["code"], "validation_error", res_persona)
                    self.assertEqual(self._capture_db_state(db_path), before_non_owner)

            # 3. Unheld ordinary H1 reminder delivery via HostDriverEngine WITHOUT h1_recipients allowlist, PLUS genuine host denials (gateway consent & host AssigneeGate).
            with self.subTest(check="unheld_delivery_without_allowlist_and_host_denial"):
                db_path = self._db_path("w6_3b_unheld_delivery.sqlite3")
                clock = handoff.SyntheticClock(clock_ts)
                store = self._open_store(db_path)
                store.seed_task(
                    board_id=SYN_BOARD,
                    tenant_id="t1",
                    task_id="t_aa600003",
                    current_manual_run_id=1,
                    owner_id="owner-a",
                    status="running",
                    claim_token="manual:owner-a",
                )
                svc = handoff.OfflineHandoffService(store, clock)
                has_grants = "grants" in inspect.signature(handoff.PrincipalContext).parameters
                send_ctx = (
                    handoff.PrincipalContext(
                        "owner-a",
                        handoff.Scope(SYN_BOARD, "t1", "t_aa600003", 1),
                        frozenset({getattr(handoff, "GRANT_HANDOFF_SEND", "handoff:send")}),
                    )
                    if has_grants
                    else handoff.PrincipalContext(
                        "owner-a",
                        handoff.Scope(SYN_BOARD, "t1", "t_aa600003", 1),
                    )
                )
                # Seed a handoff to recip-any (no allowlist!) with immediate attempt #1 already failed/route_unavailable.
                if not has_grants:
                    h_res = svc._create_handoff_immediate_route_unavailable(
                        send_ctx,
                        {
                            "request_id": "req-w6-unheld-1",
                            "recipient_id": "recip-any",
                            "report_kind": "decision",
                            "summary": "unheld delivery without allowlist",
                            "completed": "a",
                            "remaining": "b",
                            "next_action": "ack",
                        },
                    )
                else:
                    # On pre-3B code, seed task_principals so handoff creation works and we test HostDriverEngine's allowlist gate.
                    store.seed_task(
                        board_id=SYN_BOARD,
                        tenant_id="t1",
                        task_id="t_aa600004",
                        current_manual_run_id=1,
                        owner_id="owner-a",
                        status="running",
                        claim_token="manual:owner-a",
                        eligible_recipients=("recip-any",),
                    )
                    send_ctx2 = handoff.PrincipalContext(
                        "owner-a",
                        handoff.Scope(SYN_BOARD, "t1", "t_aa600004", 1),
                        frozenset({getattr(handoff, "GRANT_HANDOFF_SEND", "handoff:send")}),
                    )
                    h_res = svc._create_handoff_immediate_route_unavailable(
                        send_ctx2,
                        {
                            "request_id": "req-w6-unheld-1",
                            "recipient_id": "recip-any",
                            "report_kind": "decision",
                            "summary": "unheld delivery without allowlist",
                            "completed": "a",
                            "remaining": "b",
                            "next_action": "ack",
                        },
                    )
                target_tid = "t_aa600003" if not has_grants else "t_aa600004"
                hid = h_res.handoff_id
                snap_unheld = _make_snap(target_tid, tenant="t1", assignee="owner-a", run_id=1)

                pol_clean = host_policy.validate_policy(
                    {
                        "version": 2,
                        "boards": [
                            {"board": SYN_BOARD, "tenant": "t1", "activity_tools": False}
                        ],
                        "self_delivery": {
                            "origin": {
                                "platform": "slack",
                                "chat_id": "C09W6",
                                "profile": "recip-any",
                            }
                        },
                    },
                    owner="recip-any",
                )
                self.assertTrue(pol_clean.ok and pol_clean.policy is not None, pol_clean)
                assert pol_clean.policy is not None

                # Genuine host delivery denial: ctx._gateway_injection_allowed() == False -> route_unavailable/gateway_injection_not_consented, 0 inject calls.
                ctx_denied = _FakeCtx(
                    "recip-any",
                    lambda: None,
                    role="gateway",
                    injection_allowed=False,
                )
                scope_denied = host_policy.PluginScope.capture_at_register(ctx_denied)
                hd_denied = host_delivery.HostDelivery(
                    scope=scope_denied,
                    self_delivery=pol_clean.policy.self_delivery,
                    clock=clock.now,
                    scope_checker=lambda s, **kw: host_policy.ScopeCheckResult(
                        ok=True, reason="ok", owner="recip-any"
                    ),
                )
                deny_out = hd_denied.deliver(
                    watchdog.DeliveryRequest(
                        kind="h1_reminder",
                        board_identity=SYN_BOARD,
                        tenant="t1",
                        task_id=target_tid,
                        run_id=1,
                        recipient_id="recip-any",
                        route=watchdog.VerifiedAssigneeRoute(
                            assignee_id="recip-any",
                            route_id="self",
                            channel="inject",
                            authority_verified=True,
                        ),
                        prompt="ignored",
                        send_nonce="a" * 32,
                        handoff_id=hid,
                        attempt_id=1,
                        attempt_number=2,
                        attempt_kind="reminder",
                    )
                )
                self.assertEqual(deny_out.status, "route_unavailable")
                self.assertEqual(deny_out.reason, "gateway_injection_not_consented")
                self.assertTrue(deny_out.proven_non_send)
                self.assertEqual(ctx_denied.inject_calls, [])

                # HostDriverEngine unheld H1 scan delivers to recip-any WITHOUT h1_recipients allowlist,
                # while host AssigneeGate denial still blocks unclaimable assignees!
                clock.advance(handoff.REMINDER_COOLDOWN_SECONDS)
                delivered_reqs: list[watchdog.DeliveryRequest] = []
                ctx_recip_drv = _FakeCtx("recip-any", lambda: None, role="gateway")
                scope_recip_drv = host_policy.PluginScope.capture_at_register(ctx_recip_drv)

                class _OtherOrch:
                    def resolve(self, slug: str):
                        return host_policy.OrchestratorResolution(
                            status="mapped",
                            profile="other-orch",
                            source="base",
                            reason="ok",
                        )

                # First: genuine host AssigneeGate denial blocks card without delivering.
                eng_gate_deny = host_driver.HostDriverEngine(
                    scope=scope_recip_drv,
                    policy=pol_clean.policy,
                    orchestrator_resolver=_OtherOrch(),
                    clock=clock.now,
                    list_boards=lambda names: (SYN_BOARD,),
                    open_board_store=lambda slug, **kw: _FakeBoardStore(
                        handoff.SQLiteHandoffStore(db_path), owned=True
                    ),
                    snapshot_provider_factory=lambda slug: (lambda: (snap_unheld,)),
                    snapshot_revalidator_factory=lambda slug: (
                        lambda b, t, tid: snap_unheld if tid == target_tid else None
                    ),
                    dispatcher_guard=lambda: (True, "ok"),
                    assignee_gate_builder=lambda: host_board.AssigneeGate(
                        predicate=lambda a: False, reason="ok"
                    ),
                    route_resolver=lambda exp, b, t, tid, rid: watchdog.VerifiedAssigneeRoute(
                        assignee_id=exp, route_id="self", channel="inject", authority_verified=True
                    ),
                    delivery_sink=lambda req: (
                        delivered_reqs.append(req),
                        watchdog.DeliveryOutcome(
                            status="accepted",
                            receipt_id="e" * 64,
                            send_nonce=req.send_nonce,
                            live_receipt=False,
                        ),
                    )[1],
                    scope_checker=lambda s, **kw: host_policy.ScopeCheckResult(
                        ok=True, reason="ok", owner="recip-any"
                    ),
                )
                r_gate_deny = eng_gate_deny.run_boards()
                self.assertEqual(delivered_reqs, [])
                self.assertEqual(
                    r_gate_deny["boards"][SYN_BOARD].get("h1_card_reasons", {}).get(target_tid),
                    "h1_scan_unauthorized",
                    r_gate_deny,
                )

                # Second: host AssigneeGate allows -> ordinary unheld H1 delivery succeeds without any plugin allowlist!
                eng_allow = host_driver.HostDriverEngine(
                    scope=scope_recip_drv,
                    policy=pol_clean.policy,
                    orchestrator_resolver=_OtherOrch(),
                    clock=clock.now,
                    list_boards=lambda names: (SYN_BOARD,),
                    open_board_store=lambda slug, **kw: _FakeBoardStore(
                        handoff.SQLiteHandoffStore(db_path), owned=True
                    ),
                    snapshot_provider_factory=lambda slug: (lambda: (snap_unheld,)),
                    snapshot_revalidator_factory=lambda slug: (
                        lambda b, t, tid: snap_unheld if tid == target_tid else None
                    ),
                    dispatcher_guard=lambda: (True, "ok"),
                    assignee_gate_builder=lambda: host_board.AssigneeGate(
                        predicate=lambda a: True, reason="ok"
                    ),
                    route_resolver=lambda exp, b, t, tid, rid: watchdog.VerifiedAssigneeRoute(
                        assignee_id=exp, route_id="self", channel="inject", authority_verified=True
                    ),
                    delivery_sink=lambda req: (
                        delivered_reqs.append(req),
                        watchdog.DeliveryOutcome(
                            status="accepted",
                            receipt_id="f" * 64,
                            send_nonce=req.send_nonce,
                            live_receipt=False,
                        ),
                    )[1],
                    scope_checker=lambda s, **kw: host_policy.ScopeCheckResult(
                        ok=True, reason="ok", owner="recip-any"
                    ),
                )
                r_allow = eng_allow.run_boards()
                self.assertEqual(
                    len(delivered_reqs),
                    1,
                    f"Ordinary unheld H1 delivery must succeed without h1_recipients allowlist: {r_allow!r}",
                )
                self.assertEqual(delivered_reqs[0].recipient_id, "recip-any")
                self.assertEqual(delivered_reqs[0].handoff_id, hid)

    def test_w7_01_contradictory_outcomes_bare_failed_and_fresh_reader_controls(
        self,
    ) -> None:
        """W7-A: contradictory proven failed vs unknown/sent cannot leave usable non-send across restart in either order; bare failed without producer proof never synthesizes proven_non_send=1; preserves 899/900 cooldown, cap, idempotency, 7-key mismatch, and holds."""
        import handoff

        def _ctx(
            principal_id: str,
            *,
            board_id: str = SYN_BOARD,
            tenant_id: str = SYN_TENANT,
            task_id: str = SYN_TASK_PROG,
            manual_run_id: int = 1,
        ) -> handoff.PrincipalContext:
            return handoff.PrincipalContext(
                principal_id=principal_id,
                scope=handoff.Scope(
                    board_id=board_id,
                    tenant_id=tenant_id,
                    task_id=task_id,
                    manual_run_id=manual_run_id,
                ),
            )

        def _payload(req_id: str, recipient_id: str = SYN_RECIPIENT) -> dict[str, object]:
            return {
                "request_id": req_id,
                "recipient_id": recipient_id,
                "report_kind": "decision",
                "summary": f"w7 outcome test {req_id}",
                "completed": "step 1",
                "remaining": "step 2",
                "next_action": "ack",
            }

        def _read_producer_rows(db_path: str, hid: str) -> list[tuple[object, ...]]:
            with contextlib.closing(sqlite3.connect(db_path)) as conn:
                rows = conn.execute(
                    """
                    SELECT attempt_id, attempt_number, outcome, proven_non_send
                    FROM sender_attempt_outcomes
                    WHERE handoff_id = ?
                    ORDER BY attempt_number ASC, attempt_id ASC
                    """,
                    (hid,),
                ).fetchall()
            return [tuple(r) for r in rows]

        # 1. Contradictory producer vs record_attempt_result in BOTH orders (failed vs unknown, failed vs delivered_unacked).
        conflict_cases = (
            ("failed_then_unknown", ("failed", True), "unknown"),
            ("failed_then_sent", ("failed", True), "delivered_unacked"),
            ("unknown_then_failed", ("unknown", False), "failed"),
            ("sent_then_failed", ("delivered_unacked", False), "failed"),
        )
        for label, (prod_out, prod_proven), settle_out in conflict_cases:
            with self.subTest(conflict_settle=label):
                db_path = self._db_path(f"w7_conflict_settle_{label}.sqlite3")
                clock = handoff.SyntheticClock(1_700_500_000)
                store1 = self._open_store(db_path)
                store1.seed_task(
                    board_id=SYN_BOARD,
                    tenant_id=SYN_TENANT,
                    task_id=SYN_TASK_PROG,
                    current_manual_run_id=1,
                    owner_id=SYN_OWNER,
                    status="running",
                    claim_token=f"manual:{SYN_OWNER}",
                )
                svc1 = handoff.OfflineHandoffService(store1, clock)
                owner_ctx = _ctx(SYN_OWNER)
                created = svc1.create_handoff(owner_ctx, _payload(f"req-cs-{label}"))
                hid = created.handoff_id
                att_id = created.notification.attempt_id
                assert att_id is not None

                store1.record_producer_attempt_outcome(
                    board_id=SYN_BOARD,
                    tenant_id=SYN_TENANT,
                    task_id=SYN_TASK_PROG,
                    manual_run_id=1,
                    handoff_id=hid,
                    attempt_id=att_id,
                    attempt_number=1,
                    outcome=prod_out,
                    proven_non_send=prod_proven,
                    recorded_at=clock.now(),
                    detail="producer_first",
                )
                with self.assertRaises(handoff.ConsistencyError):
                    svc1.record_attempt_result(
                        owner_ctx,
                        handoff_id=hid,
                        attempt_id=att_id,
                        outcome=settle_out,
                        detail="contradictory_settle",
                    )
                store1.close()

                # Fresh reader #1 and repeated reopen #2: NO usable non-send remains across restart.
                for reopen_idx in (1, 2):
                    store_r = self._open_store(db_path)
                    svc_r = handoff.OfflineHandoffService(store_r, clock)
                    clock.advance(handoff.REMINDER_COOLDOWN_SECONDS + 100)
                    dec = svc_r.admit_reminder(owner_ctx, hid)
                    self.assertFalse(
                        dec.admitted,
                        f"{label} reopen#{reopen_idx} must never retry after contradiction: {dec!r}",
                    )
                    self.assertEqual(dec.reason, "unresolved_unknown", (label, reopen_idx, dec))
                    atts = store_r.list_attempts(hid)
                    self.assertEqual(len(atts), 1)
                    self.assertEqual(atts[0].status, "unknown")
                    self.assertEqual(
                        _read_producer_rows(db_path, hid),
                        [(att_id, 1, "unknown", 0)],
                    )
                    store_r.close()

        # 2. Contradictory producer writes while attempt stays in_flight (crash before settlement) in BOTH orders.
        prod_pair_cases = (
            ("prod_failed_then_unknown", ("failed", True), ("unknown", False)),
            ("prod_failed_then_sent", ("failed", True), ("delivered_unacked", False)),
            ("prod_unknown_then_failed", ("unknown", False), ("failed", True)),
            ("prod_sent_then_failed", ("delivered_unacked", False), ("failed", True)),
        )
        for label, first_pair, second_pair in prod_pair_cases:
            with self.subTest(conflict_producer=label):
                db_path = self._db_path(f"w7_conflict_prod_{label}.sqlite3")
                clock = handoff.SyntheticClock(1_700_510_000)
                store1 = self._open_store(db_path)
                store1.seed_task(
                    board_id=SYN_BOARD,
                    tenant_id=SYN_TENANT,
                    task_id=SYN_TASK_PROG,
                    current_manual_run_id=1,
                    owner_id=SYN_OWNER,
                    status="running",
                    claim_token=f"manual:{SYN_OWNER}",
                )
                svc1 = handoff.OfflineHandoffService(store1, clock)
                owner_ctx = _ctx(SYN_OWNER)
                created = svc1.create_handoff(owner_ctx, _payload(f"req-cp-{label}"))
                hid = created.handoff_id
                att_id = created.notification.attempt_id
                assert att_id is not None

                store1.record_producer_attempt_outcome(
                    board_id=SYN_BOARD,
                    tenant_id=SYN_TENANT,
                    task_id=SYN_TASK_PROG,
                    manual_run_id=1,
                    handoff_id=hid,
                    attempt_id=att_id,
                    attempt_number=1,
                    outcome=first_pair[0],
                    proven_non_send=first_pair[1],
                    recorded_at=clock.now(),
                    detail="first_signal",
                )
                store1.record_producer_attempt_outcome(
                    board_id=SYN_BOARD,
                    tenant_id=SYN_TENANT,
                    task_id=SYN_TASK_PROG,
                    manual_run_id=1,
                    handoff_id=hid,
                    attempt_id=att_id,
                    attempt_number=1,
                    outcome=second_pair[0],
                    proven_non_send=second_pair[1],
                    recorded_at=clock.now(),
                    detail="second_signal",
                )
                self.assertEqual(store1.list_attempts(hid)[0].status, "in_flight")
                store1.close()

                for reopen_idx in (1, 2):
                    store_r = self._open_store(db_path)
                    svc_r = handoff.OfflineHandoffService(store_r, clock)
                    clock.advance(handoff.REMINDER_COOLDOWN_SECONDS + 100)
                    dec = svc_r.admit_reminder(owner_ctx, hid)
                    self.assertFalse(dec.admitted, (label, reopen_idx, dec))
                    self.assertEqual(dec.reason, "unresolved_unknown", (label, reopen_idx, dec))
                    atts = store_r.list_attempts(hid)
                    self.assertEqual(len(atts), 1)
                    self.assertEqual(atts[0].status, "unknown")
                    self.assertEqual(
                        _read_producer_rows(db_path, hid),
                        [(att_id, 1, "unknown", 0)],
                    )
                    store_r.close()

        # 3. Bare failed without producer proof MUST NOT synthesize proven_non_send=1 in sender_attempt_outcomes,
        #    and any later contradictory producer signal poisons both tables to unknown across restart.
        with self.subTest(case="no_bare_failed_synthesized_proven_non_send"):
            db_path = self._db_path("w7_bare_failed.sqlite3")
            clock = handoff.SyntheticClock(1_700_520_000)
            store1 = self._open_store(db_path)
            store1.seed_task(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                current_manual_run_id=1,
                owner_id=SYN_OWNER,
                status="running",
                claim_token=f"manual:{SYN_OWNER}",
            )
            svc1 = handoff.OfflineHandoffService(store1, clock)
            owner_ctx = _ctx(SYN_OWNER)
            created = svc1.create_handoff(owner_ctx, _payload("req-bare-fail"))
            hid = created.handoff_id
            att_id = created.notification.attempt_id
            assert att_id is not None

            svc1.record_attempt_result(
                owner_ctx,
                handoff_id=hid,
                attempt_id=att_id,
                outcome="failed",
                detail="bare_without_producer_proof",
            )
            prod_rows = _read_producer_rows(db_path, hid)
            self.assertFalse(
                any(r[2] == "failed" and r[3] == 1 for r in prod_rows),
                f"Bare record_attempt_result(failed) without producer proof must never synthesize proven_non_send=1: {prod_rows!r}",
            )
            self.assertEqual(prod_rows, [])

            # Later contradictory unknown/sent producer outcome poisons attempt to unknown across restart.
            store1.record_producer_attempt_outcome(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                manual_run_id=1,
                handoff_id=hid,
                attempt_id=att_id,
                attempt_number=1,
                outcome="delivered_unacked",
                proven_non_send=False,
                recorded_at=clock.now(),
                detail="late_producer_sent",
            )
            store1.close()

            store2 = self._open_store(db_path)
            svc2 = handoff.OfflineHandoffService(store2, clock)
            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS + 100)
            dec = svc2.admit_reminder(owner_ctx, hid)
            self.assertFalse(dec.admitted, dec)
            self.assertEqual(dec.reason, "unresolved_unknown", dec)
            self.assertEqual(store2.list_attempts(hid)[0].status, "unknown")
            self.assertEqual(_read_producer_rows(db_path, hid), [(att_id, 1, "unknown", 0)])
            store2.close()

        # 4. Unproven producer failed (proven_non_send=False) persists as unknown and stays held across repeated reopen.
        with self.subTest(case="unproven_producer_failed_held_repeated_reopen"):
            db_path = self._db_path("w7_unproven_prod_failed.sqlite3")
            clock = handoff.SyntheticClock(1_700_525_000)
            store1 = self._open_store(db_path)
            store1.seed_task(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                current_manual_run_id=1,
                owner_id=SYN_OWNER,
                status="running",
                claim_token=f"manual:{SYN_OWNER}",
            )
            svc1 = handoff.OfflineHandoffService(store1, clock)
            owner_ctx = _ctx(SYN_OWNER)
            created = svc1.create_handoff(owner_ctx, _payload("req-unproven-prod"))
            hid = created.handoff_id
            att_id = created.notification.attempt_id
            assert att_id is not None
            store1.record_producer_attempt_outcome(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                manual_run_id=1,
                handoff_id=hid,
                attempt_id=att_id,
                attempt_number=1,
                outcome="failed",
                proven_non_send=False,
                recorded_at=clock.now(),
                detail="unproven_fail",
            )
            store1.close()

            for reopen_idx in (1, 2):
                store_r = self._open_store(db_path)
                svc_r = handoff.OfflineHandoffService(store_r, clock)
                clock.advance(handoff.REMINDER_COOLDOWN_SECONDS + 100)
                dec = svc_r.admit_reminder(owner_ctx, hid)
                self.assertFalse(dec.admitted, (reopen_idx, dec))
                self.assertEqual(dec.reason, "unresolved_unknown")
                self.assertEqual(_read_producer_rows(db_path, hid), [(att_id, 1, "unknown", 0)])
                store_r.close()

        # 5. Seven-key identity mismatch (all 7 keys individually), negative 899/900 cooldown, cap, idempotency, and old in_flight hold.
        with self.subTest(case="seven_key_mismatch_cooldown_899_900_cap_idempotency"):
            db_path = self._db_path("w7_seven_keys_and_controls.sqlite3")
            clock = handoff.SyntheticClock(1_700_530_000)
            store1 = self._open_store(db_path)
            store1.seed_task(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                current_manual_run_id=1,
                owner_id=SYN_OWNER,
                status="running",
                claim_token=f"manual:{SYN_OWNER}",
            )
            svc1 = handoff.OfflineHandoffService(store1, clock)
            owner_ctx = _ctx(SYN_OWNER)
            p_main = _payload("req-7key-main")
            h1 = svc1.create_handoff(owner_ctx, p_main)
            h_old = svc1.create_handoff(owner_ctx, _payload("req-7key-old-inflight"))
            hid = h1.handoff_id
            att1_id = h1.notification.attempt_id
            assert att1_id is not None

            # Idempotent replay creates zero extra attempts.
            rep = svc1.create_handoff(owner_ctx, p_main)
            self.assertTrue(rep.replayed)
            self.assertEqual(rep.notification.reason, "idempotent_replay")
            self.assertEqual(len(store1.list_attempts(hid)), 1)

            # All 7 keys individually mismatched cannot unblock h1's in_flight attempt #1.
            for mm_board, mm_ten, mm_task, mm_run, mm_hid, mm_aid, mm_num in (
                ("other-board", SYN_TENANT, SYN_TASK_PROG, 1, hid, att1_id, 1),
                (SYN_BOARD, "other-tenant", SYN_TASK_PROG, 1, hid, att1_id, 1),
                (SYN_BOARD, SYN_TENANT, "t_ff999999", 1, hid, att1_id, 1),
                (SYN_BOARD, SYN_TENANT, SYN_TASK_PROG, 2, hid, att1_id, 1),
                (SYN_BOARD, SYN_TENANT, SYN_TASK_PROG, 1, h_old.handoff_id, att1_id, 1),
                (SYN_BOARD, SYN_TENANT, SYN_TASK_PROG, 1, hid, att1_id + 777, 1),
                (SYN_BOARD, SYN_TENANT, SYN_TASK_PROG, 1, hid, att1_id, 2),
            ):
                store1.record_producer_attempt_outcome(
                    board_id=mm_board,
                    tenant_id=mm_ten,
                    task_id=mm_task,
                    manual_run_id=mm_run,
                    handoff_id=mm_hid,
                    attempt_id=mm_aid,
                    attempt_number=mm_num,
                    outcome="failed",
                    proven_non_send=True,
                    recorded_at=clock.now(),
                    detail="seven_key_mismatch",
                )
            store1.close()

            store2 = self._open_store(db_path)
            svc2 = handoff.OfflineHandoffService(store2, clock)
            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS - 1)  # +899s
            dec_mm = svc2.admit_reminder(owner_ctx, hid)
            self.assertFalse(dec_mm.admitted)
            self.assertEqual(dec_mm.reason, "in_flight")

            # Now record exact 7-key proven non-send for attempt #1 -> still blocked at +899s (cooldown), admitted at exact +900s!
            store2.record_producer_attempt_outcome(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                manual_run_id=1,
                handoff_id=hid,
                attempt_id=att1_id,
                attempt_number=1,
                outcome="failed",
                proven_non_send=True,
                recorded_at=clock.now(),
                detail="exact_7key_proven",
            )
            dec_899 = svc2.admit_reminder(owner_ctx, hid)
            self.assertFalse(dec_899.admitted)
            self.assertEqual(dec_899.reason, "cooldown")
            self.assertEqual(store2.list_attempts(hid)[0].status, "failed")

            clock.advance(1)  # exact +900s
            dec_900 = svc2.admit_reminder(owner_ctx, hid)
            self.assertTrue(dec_900.admitted)
            self.assertEqual(dec_900.attempt_number, 2)
            assert dec_900.attempt_id is not None
            store2.record_producer_attempt_outcome(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                manual_run_id=1,
                handoff_id=hid,
                attempt_id=dec_900.attempt_id,
                attempt_number=2,
                outcome="delivered_unacked",
                proven_non_send=False,
                recorded_at=clock.now(),
                detail="rem2_sent",
            )
            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS)
            dec_3 = svc2.admit_reminder(owner_ctx, hid)
            self.assertTrue(dec_3.admitted)
            self.assertEqual(dec_3.attempt_number, 3)
            assert dec_3.attempt_id is not None
            store2.record_producer_attempt_outcome(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                manual_run_id=1,
                handoff_id=hid,
                attempt_id=dec_3.attempt_id,
                attempt_number=3,
                outcome="delivered_unacked",
                proven_non_send=False,
                recorded_at=clock.now(),
                detail="rem3_sent",
            )
            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS)
            dec_cap = svc2.admit_reminder(owner_ctx, hid)
            self.assertFalse(dec_cap.admitted)
            self.assertEqual(dec_cap.reason, "attempt_cap")

            # Old in_flight without producer proof stays held across reopen even at +2700s.
            dec_old = svc2.admit_reminder(owner_ctx, h_old.handoff_id)
            self.assertFalse(dec_old.admitted)
            self.assertEqual(dec_old.reason, "in_flight")
            store2.close()

    def test_w7_02_host_delivery_explicit_false_vs_none_and_malformed_non_bools(
        self,
    ) -> None:
        """W7-A: host_delivery.py only explicit False qualifies as proven_non_send; None and malformed non-bools are ambiguous unknown across crash & reopen."""
        import handoff
        import watchdog

        with self._load_host_modules() as (_hs, _hb, host_policy, host_delivery, _hdrv):
            class _InjectReturnCtx:
                def __init__(self, return_value: object) -> None:
                    self.profile_name = "recip-a"
                    self._return_value = return_value

                def sdk_profiles(self):
                    return (("recip-a",), "recip-a")

                def process_role(self):
                    return "gateway"

                def _gateway_injection_allowed(self) -> bool:
                    return True

                def inject_message(self, payload: str, *, origin: dict[str, object]):
                    del payload, origin
                    return self._return_value

            class _TempBoardStore:
                def __init__(self, st: handoff.SQLiteHandoffStore) -> None:
                    self.activity_store = st

                def close(self) -> None:
                    self.activity_store.close()

            sd_cfg = host_policy.SelfDeliveryConfig(
                origin={"platform": "slack", "chat_id": "C09W7HD", "profile": "recip-a"},
                platform="slack",
                chat_id="C09W7HD",
                profile="recip-a",
            )

            cases: tuple[tuple[str, object, str, bool, str, bool, str], ...] = (
                ("explicit_false", False, "transient_non_send", True, "failed", True, "reminder_admitted"),
                ("return_none", None, "unknown", False, "unknown", False, "unresolved_unknown"),
                ("return_zero_int", 0, "unknown", False, "unknown", False, "unresolved_unknown"),
                ("return_one_int", 1, "unknown", False, "unknown", False, "unresolved_unknown"),
                ("return_empty_str", "", "unknown", False, "unknown", False, "unresolved_unknown"),
                ("return_str_false", "false", "unknown", False, "unknown", False, "unresolved_unknown"),
                ("return_dict", {"ok": False}, "unknown", False, "unknown", False, "unresolved_unknown"),
            )
            for (
                label,
                ret_val,
                expect_deliv_status,
                expect_proven,
                expect_att_status,
                expect_retry,
                expect_reason,
            ) in cases:
                with self.subTest(inject_return=label):
                    db_path = self._db_path(f"w7_hd_ret_{label}.sqlite3")
                    clock = handoff.SyntheticClock(1_700_540_000)
                    store1 = self._open_store(db_path)
                    store1.seed_task(
                        board_id=SYN_BOARD,
                        tenant_id=SYN_TENANT,
                        task_id=SYN_TASK_PROG,
                        current_manual_run_id=1,
                        owner_id=SYN_OWNER,
                        status="running",
                        claim_token=f"manual:{SYN_OWNER}",
                    )
                    svc1 = handoff.OfflineHandoffService(store1, clock)
                    owner_ctx = self._make_principal(SYN_OWNER, task_id=SYN_TASK_PROG)
                    created = svc1.create_handoff(
                        owner_ctx,
                        {
                            "request_id": f"req-w7-ret-{label}",
                            "recipient_id": "recip-a",
                            "report_kind": "decision",
                            "summary": f"inject return {label}",
                            "completed": "a",
                            "remaining": "b",
                            "next_action": "ack",
                        },
                    )
                    hid = created.handoff_id
                    att1_id = created.notification.attempt_id
                    assert att1_id is not None

                    fake_ctx = _InjectReturnCtx(ret_val)
                    scope = host_policy.PluginScope.capture_at_register(fake_ctx)
                    hd_obj = host_delivery.HostDelivery(
                        scope=scope,
                        self_delivery=sd_cfg,
                        clock=clock.now,
                        scope_checker=lambda s, **kw: host_policy.ScopeCheckResult(
                            ok=True, reason="ok", owner="recip-a"
                        ),
                        open_board_store=lambda slug, **kw: _TempBoardStore(
                            handoff.SQLiteHandoffStore(db_path)
                        ),
                    )
                    out = hd_obj.deliver(
                        watchdog.DeliveryRequest(
                            kind="h1_reminder",
                            board_identity=SYN_BOARD,
                            tenant=SYN_TENANT,
                            task_id=SYN_TASK_PROG,
                            run_id=1,
                            recipient_id="recip-a",
                            route=watchdog.VerifiedAssigneeRoute(
                                assignee_id="recip-a",
                                route_id="self",
                                channel="inject",
                                authority_verified=True,
                            ),
                            prompt="ignored",
                            send_nonce="e" * 32,
                            handoff_id=hid,
                            attempt_id=att1_id,
                            attempt_number=1,
                            attempt_kind="immediate",
                        )
                    )
                    self.assertEqual(out.status, expect_deliv_status, (label, out))
                    self.assertIs(out.proven_non_send, expect_proven, (label, out))
                    # Simulate crash before record_attempt_result.
                    self.assertEqual(store1.list_attempts(hid)[0].status, "in_flight")
                    store1.close()

                    # Fresh reader across reopen: verify explicit negative 899/900 on False and permanent hold on non-bools.
                    store2 = self._open_store(db_path)
                    svc2 = handoff.OfflineHandoffService(store2, clock)
                    clock.advance(handoff.REMINDER_COOLDOWN_SECONDS - 1)  # +899s
                    dec_899 = svc2.admit_reminder(owner_ctx, hid)
                    self.assertFalse(dec_899.admitted, (label, dec_899))
                    self.assertEqual(
                        dec_899.reason,
                        "cooldown" if expect_retry else "unresolved_unknown",
                        (label, dec_899),
                    )
                    self.assertEqual(store2.list_attempts(hid)[0].status, expect_att_status)

                    clock.advance(1)  # +900s
                    dec_900 = svc2.admit_reminder(owner_ctx, hid)
                    self.assertEqual(dec_900.admitted, expect_retry, (label, dec_900))
                    self.assertEqual(dec_900.reason, expect_reason, (label, dec_900))
                    self.assertEqual(len(store2.list_attempts(hid)), 2 if expect_retry else 1)
                    store2.close()

                    if not expect_retry:
                        # Repeated reopen still held even after +10,000s.
                        store3 = self._open_store(db_path)
                        svc3 = handoff.OfflineHandoffService(store3, clock)
                        clock.advance(10_000)
                        dec_rep = svc3.admit_reminder(owner_ctx, hid)
                        self.assertFalse(dec_rep.admitted)
                        self.assertEqual(dec_rep.reason, "unresolved_unknown")
                        self.assertEqual(len(store3.list_attempts(hid)), 1)
                        store3.close()

    def test_w7_03_registered_below_cap_attempt2_crash_no_ack_and_ack_before_recovery(
        self,
    ) -> None:
        """W7-A: actual registered reminder #1 (attempt #2, BELOW cap=3) accepted receipt crash before settlement: (a) no-ACK counts #2 once with no resend and permits distinct later #3 at due time; (b) ACK-before-recovery race reconciles #2 to delivered_unacked, retains ACK, and maintains silence."""
        import card_predicate
        import handoff
        import watchdog

        with self._load_host_modules() as (_hs, _hb, host_policy, _hd, host_driver):
            def _make_policy() -> dict[str, object]:
                return {
                    "version": 2,
                    "boards": [
                        {
                            "board": SYN_BOARD,
                            "tenant": SYN_TENANT,
                            "activity_tools": True,
                        }
                    ],
                }

            class _FakeCtx:
                def __init__(self, profile: str) -> None:
                    self.profile_name = profile

                def sdk_profiles(self):
                    return ((self.profile_name,), self.profile_name)

                def process_role(self):
                    return "cli"

                def get_config(self, key: str):
                    if key == "policy":
                        return _make_policy()
                    return None

            class _FakeBoardStore:
                def __init__(self, st: handoff.SQLiteHandoffStore) -> None:
                    self.activity_store = st
                    self._closed = False

                def check_board_identity(self) -> None:
                    return None

                def close(self) -> None:
                    self._closed = True
                    self.activity_store.close()

            def _make_snap(task_id: str, started_at: int) -> card_predicate.CardSnapshot:
                return card_predicate.CardSnapshot(
                    board_identity=SYN_BOARD,
                    tenant=SYN_TENANT,
                    task=card_predicate.TaskRow(
                        id=task_id,
                        status="running",
                        assignee="owner-a",
                        tenant=SYN_TENANT,
                        current_run_id=1,
                        claim_lock="manual:owner-a",
                    ),
                    runs=(
                        card_predicate.RunRow(
                            id=1,
                            task_id=task_id,
                            status="running",
                            profile="owner-a",
                            claim_lock="manual:owner-a",
                            started_at=started_at,
                        ),
                    ),
                )

            def _build_tools(profile: str, db_path: str, clock_obj: handoff.SyntheticClock, snap):
                scope = host_policy.PluginScope.capture_at_register(_FakeCtx(profile))
                rt = host_driver.build_host_tool_runtime(
                    scope=scope,
                    engine=None,
                    delivery=None,
                    clock=clock_obj.now,
                    open_board_store=lambda slug, **kw: _FakeBoardStore(
                        handoff.SQLiteHandoffStore(db_path)
                    ),
                    snapshot_revalidator=lambda b, t, tid: snap if tid == snap.task.id else None,
                )
                self.assertIsNotNone(rt)
                assert rt is not None
                reg = _SyntheticPluginContext()
                watchdog.register_h1_tools(reg, offline_runtime=rt)
                return reg

            def _make_narrow_rt(clock_obj: handoff.SyntheticClock, sink):
                class _NarrowRt:
                    has_delivery_sink = True

                    def read_clock(self) -> float:
                        return float(clock_obj.now())

                    def check_dispatcher_guard(self) -> tuple[bool, str]:
                        return (True, "ok")

                    def resolve_verified_route(
                        self,
                        *,
                        expected_assignee: str,
                        board_identity: str,
                        tenant: str | None,
                        task_id: str,
                        run_id: int,
                    ):
                        return (
                            watchdog.VerifiedAssigneeRoute(
                                assignee_id=expected_assignee,
                                route_id="self",
                                channel="inject",
                                authority_verified=True,
                            ),
                            "ok",
                        )

                    def deliver(self, req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
                        return sink(req)

                return _NarrowRt()

            for scenario in ("no_ack_below_cap", "ack_before_recovery_race"):
                with self.subTest(scenario=scenario):
                    db_path = self._db_path(f"w7_below_cap_{scenario}.sqlite3")
                    task_id = "t_77000001" if scenario == "no_ack_below_cap" else "t_77000002"
                    t0 = 1_700_550_000
                    clock = handoff.SyntheticClock(t0)
                    snap = _make_snap(task_id, started_at=t0 - 100)

                    reg_owner = _build_tools("owner-a", db_path, clock, snap)
                    created = reg_owner.call(
                        "kanban_handoff",
                        {
                            "board": SYN_BOARD,
                            "task_id": task_id,
                            "run_id": 1,
                            "request_id": f"req-w7-{scenario}",
                            "recipient": "recip-a",
                            "report": "decision",
                            "summary": f"below-cap crash {scenario}",
                            "completed": "step 1",
                            "remaining": "step 2",
                            "next_action": "ack",
                        },
                    )
                    self.assertIs(created["ok"], True, created)
                    hid = str(created["persistence"]["handoff_id"])
                    att1_id = created["notification"]["attempt_id"]
                    self.assertIsInstance(att1_id, int)

                    # Advance to due time for attempt #2 (reminder #1, BELOW MAX_TOTAL_ATTEMPTS=3).
                    clock.advance(handoff.REMINDER_COOLDOWN_SECONDS)
                    t_att2 = clock.now()
                    delivered_reqs: list[watchdog.DeliveryRequest] = []

                    def _accept_sink(
                        req: watchdog.DeliveryRequest,
                        _log: list[watchdog.DeliveryRequest] = delivered_reqs,
                    ) -> watchdog.DeliveryOutcome:
                        _log.append(req)
                        return watchdog.DeliveryOutcome(
                            status="accepted",
                            receipt_id=f"r{len(_log):063d}",
                            send_nonce=req.send_nonce,
                            proven_non_send=False,
                            reason="ok",
                            live_receipt=True,
                        )

                    store1 = self._open_store(db_path)
                    svc1 = handoff.OfflineHandoffService(
                        store1, clock, reminder_recipient="recip-a"
                    )
                    owner_ctx = self._make_principal("owner-a", task_id=task_id)
                    rt1 = watchdog.OfflineH1Runtime(
                        service=svc1, principal_resolver=lambda: owner_ctx
                    )
                    coord1 = watchdog.H1Coordinator()

                    # Crash BEFORE record_attempt_result settles attempt #2 (producer outcome already persisted!).
                    orig_record = svc1.record_attempt_result
                    svc1.record_attempt_result = lambda *a, **kw: (_ for _ in ()).throw(  # type: ignore[method-assign]
                        RuntimeError("simulated crash before attempt #2 settlement")
                    )
                    try:
                        coord1.scan_h1_once(
                            _make_narrow_rt(clock, _accept_sink),
                            h1_runtime_provider=lambda: (rt1,),
                        )
                    finally:
                        svc1.record_attempt_result = orig_record  # type: ignore[method-assign]

                    self.assertEqual(len(delivered_reqs), 1)
                    self.assertEqual(delivered_reqs[0].attempt_number, 2)
                    att2_id = delivered_reqs[0].attempt_id
                    self.assertIsInstance(att2_id, int)
                    atts_pre = store1.list_attempts(hid)
                    self.assertEqual(len(atts_pre), 2)
                    self.assertEqual([a.attempt_id for a in atts_pre], [att1_id, att2_id])
                    self.assertEqual([a.status for a in atts_pre], ["failed", "in_flight"])
                    store1.close()

                    if scenario == "ack_before_recovery_race":
                        # Designated recipient ACKs via real registered kanban_ack BEFORE recovery runs.
                        clock.advance(60)
                        reg_recip = _build_tools("recip-a", db_path, clock, snap)
                        ack_res = reg_recip.call(
                            "kanban_ack",
                            {
                                "board": SYN_BOARD,
                                "task_id": task_id,
                                "run_id": 1,
                                "handoff_id": hid,
                            },
                        )
                        self.assertIs(ack_res["ok"], True, ack_res)
                        self.assertIs(ack_res["ack"]["acked"], True)
                        self.assertEqual(ack_res["ack"]["acked_by"], "recip-a")

                        # Restart and run recovery scan after cooldown elapsed.
                        clock.advance(handoff.REMINDER_COOLDOWN_SECONDS)
                        store2 = self._open_store(db_path)
                        svc2 = handoff.OfflineHandoffService(
                            store2, clock, reminder_recipient="recip-a"
                        )
                        rt2 = watchdog.OfflineH1Runtime(
                            service=svc2, principal_resolver=lambda: owner_ctx
                        )
                        coord2 = watchdog.H1Coordinator()
                        rec_scan = coord2.scan_h1_once(
                            _make_narrow_rt(clock, _accept_sink),
                            h1_runtime_provider=lambda: (rt2,),
                        )
                        self.assertTrue(rec_scan["ok"] and rec_scan["scanned"], rec_scan)
                        self.assertEqual(rec_scan["admitted"], [])
                        self.assertEqual(rec_scan["decisions"][hid]["reason"], "acked")
                        self.assertEqual(len(delivered_reqs), 1, "ACKed interrupted #2 must never resend")
                        atts_after = store2.list_attempts(hid)
                        self.assertEqual(len(atts_after), 2)
                        self.assertEqual([a.attempt_id for a in atts_after], [att1_id, att2_id])
                        self.assertEqual(
                            [a.status for a in atts_after],
                            ["failed", "delivered_unacked"],
                            f"ACK-before-recovery must still reconcile sent #2 to delivered_unacked: {atts_after!r}",
                        )
                        self.assertTrue(svc2.get_handoff(owner_ctx, hid).acked)
                        store2.close()

                        # Repeated reopen + large clock advance remains completely silent.
                        store3 = self._open_store(db_path)
                        svc3 = handoff.OfflineHandoffService(
                            store3, clock, reminder_recipient="recip-a"
                        )
                        clock.advance(10_000)
                        rec_scan2 = watchdog.H1Coordinator().scan_h1_once(
                            _make_narrow_rt(clock, _accept_sink),
                            h1_runtime_provider=lambda: (
                                watchdog.OfflineH1Runtime(
                                    service=svc3, principal_resolver=lambda: owner_ctx
                                ),
                            ),
                        )
                        self.assertEqual(rec_scan2["admitted"], [])
                        self.assertEqual(rec_scan2["decisions"][hid]["reason"], "acked")
                        self.assertEqual(len(delivered_reqs), 1)
                        self.assertEqual(len(store3.list_attempts(hid)), 2)
                        store3.close()
                    else:
                        # No ACK: restart before cooldown expires (+899s since att2) -> reconciles #2 to delivered_unacked, NO resend.
                        store2 = self._open_store(db_path)
                        svc2 = handoff.OfflineHandoffService(
                            store2, clock, reminder_recipient="recip-a"
                        )
                        rt2 = watchdog.OfflineH1Runtime(
                            service=svc2, principal_resolver=lambda: owner_ctx
                        )
                        coord2 = watchdog.H1Coordinator()

                        clock.advance(handoff.REMINDER_COOLDOWN_SECONDS - 1)  # +899s since t_att2
                        scan_899 = coord2.scan_h1_once(
                            _make_narrow_rt(clock, _accept_sink),
                            h1_runtime_provider=lambda: (rt2,),
                        )
                        self.assertTrue(scan_899["ok"] and scan_899["scanned"], scan_899)
                        self.assertEqual(scan_899["admitted"], [])
                        self.assertEqual(scan_899["decisions"][hid]["reason"], "cooldown")
                        self.assertEqual(len(delivered_reqs), 1, "Interrupted #2 must never be resent")
                        atts_899 = store2.list_attempts(hid)
                        self.assertEqual(len(atts_899), 2)
                        self.assertEqual([a.attempt_id for a in atts_899], [att1_id, att2_id])
                        self.assertEqual([a.status for a in atts_899], ["failed", "delivered_unacked"])
                        self.assertEqual(atts_899[1].admitted_at, t_att2)

                        # At exact +900s (due time without ACK): distinct later scheduled reminder #2 (attempt #3) IS permitted!
                        clock.advance(1)
                        scan_900 = coord2.scan_h1_once(
                            _make_narrow_rt(clock, _accept_sink),
                            h1_runtime_provider=lambda: (rt2,),
                        )
                        self.assertTrue(scan_900["ok"] and scan_900["scanned"], scan_900)
                        self.assertEqual(len(scan_900["admitted"]), 1)
                        self.assertEqual(len(delivered_reqs), 2)
                        self.assertEqual(delivered_reqs[1].attempt_number, 3)
                        att3_id = delivered_reqs[1].attempt_id
                        self.assertIsInstance(att3_id, int)
                        self.assertNotEqual(att3_id, att2_id)
                        atts_900 = store2.list_attempts(hid)
                        self.assertEqual(len(atts_900), 3)
                        self.assertEqual([a.attempt_id for a in atts_900], [att1_id, att2_id, att3_id])
                        self.assertEqual(
                            [a.status for a in atts_900],
                            ["failed", "delivered_unacked", "delivered_unacked"],
                        )

                        # Cap reached after #3: further due scan blocked with attempt_cap and zero resends.
                        clock.advance(handoff.REMINDER_COOLDOWN_SECONDS)
                        scan_cap = coord2.scan_h1_once(
                            _make_narrow_rt(clock, _accept_sink),
                            h1_runtime_provider=lambda: (rt2,),
                        )
                        self.assertEqual(scan_cap["admitted"], [])
                        self.assertEqual(scan_cap["decisions"][hid]["reason"], "attempt_cap")
                        self.assertEqual(len(delivered_reqs), 2)
                        self.assertEqual(len(store2.list_attempts(hid)), 3)
                        store2.close()

    def test_w7_04_named_recipient_syntax_reserved_validation_vs_valid_unlisted_and_controls(
        self,
    ) -> None:
        """W7-V: restore named recipient syntax/reserved validation compatible with host_policy.py:194-208 (custom cannot bind), not membership; unchanged durable state on rejection; valid unlisted succeeds with designated ACK, scope, activity opt-in, host consent, held/unheld routing."""
        import card_predicate
        import handoff
        import watchdog

        with self._load_host_modules() as (_hs, _hb, host_policy, host_delivery, host_driver):
            clock_ts = 1_700_560_000

            def _make_policy() -> dict[str, object]:
                return {
                    "version": 2,
                    "boards": [
                        {
                            "board": SYN_BOARD,
                            "tenant": "t1",
                            "activity_tools": True,
                        },
                        {
                            "board": SYN_BOARD,
                            "tenant": "t2",
                            "activity_tools": False,
                        },
                    ],
                }

            class _FakeCtx:
                def __init__(
                    self,
                    profile: str,
                    *,
                    role: str = "cli",
                    injection_allowed: bool = True,
                ) -> None:
                    self.profile_name = profile
                    self._role = role
                    self._injection_allowed = injection_allowed
                    self.inject_calls: list[object] = []

                def sdk_profiles(self):
                    return ((self.profile_name,), self.profile_name)

                def process_role(self):
                    return self._role

                def get_config(self, key: str):
                    if key == "policy":
                        return _make_policy()
                    return None

                def _gateway_injection_allowed(self) -> bool:
                    return self._injection_allowed

                def inject_message(self, payload: str, *, origin: dict[str, object]) -> bool:
                    self.inject_calls.append((payload, dict(origin)))
                    return True

            class _FakeBoardStore:
                def __init__(self, st: handoff.SQLiteHandoffStore, *, owned: bool) -> None:
                    self.activity_store = st
                    self._owned = owned
                    self._closed = False

                def check_board_identity(self) -> None:
                    return None

                def close(self) -> None:
                    self._closed = True
                    if self._owned:
                        self.activity_store.close()

            class _FakeHeld:
                def __init__(self, st: handoff.SQLiteHandoffStore, svc_obj) -> None:
                    self.board_store = _FakeBoardStore(st, owned=False)
                    self.board_service = svc_obj

            class _FakeEngine:
                def __init__(self, held: dict[str, object]) -> None:
                    self.stopped = False
                    self._held_boards = held

            def _make_snap(task_id: str, *, tenant: str) -> card_predicate.CardSnapshot:
                return card_predicate.CardSnapshot(
                    board_identity=SYN_BOARD,
                    tenant=tenant,
                    task=card_predicate.TaskRow(
                        id=task_id,
                        status="running",
                        assignee="owner-a",
                        tenant=tenant,
                        current_run_id=1,
                        claim_lock="manual:owner-a",
                    ),
                    runs=(
                        card_predicate.RunRow(
                            id=1,
                            task_id=task_id,
                            status="running",
                            profile="owner-a",
                            claim_lock="manual:owner-a",
                            started_at=clock_ts - 100,
                        ),
                    ),
                )

            for mode in ("held", "unheld"):
                with self.subTest(mode=mode):
                    db_path = self._db_path(f"w7_recip_val_{mode}.sqlite3")
                    store = self._open_store(db_path)
                    svc = handoff.OfflineHandoffService(
                        store, handoff.SyntheticClock(clock_ts)
                    )
                    snaps = {
                        "t_77000011": _make_snap("t_77000011", tenant="t1"),
                        "t_77000012": _make_snap("t_77000012", tenant="t2"),
                    }
                    is_held = mode == "held"

                    def _build_reg(profile: str) -> _SyntheticPluginContext:
                        scope = host_policy.PluginScope.capture_at_register(_FakeCtx(profile))
                        eng = _FakeEngine({SYN_BOARD: _FakeHeld(store, svc)}) if is_held else None
                        rt = host_driver.build_host_tool_runtime(
                            scope=scope,
                            engine=eng,
                            delivery=None,
                            clock=lambda: clock_ts,
                            open_board_store=lambda slug, **kw: _FakeBoardStore(
                                handoff.SQLiteHandoffStore(db_path), owned=True
                            ),
                            snapshot_revalidator=lambda b, t, tid: snaps.get(tid),
                        )
                        self.assertIsNotNone(rt)
                        assert rt is not None
                        reg = _SyntheticPluginContext()
                        watchdog.register_h1_tools(reg, offline_runtime=rt)
                        return reg

                    reg_owner = _build_reg("owner-a")
                    reg_unlisted = _build_reg("unlisted_peer-42")
                    reg_default = _build_reg("default")
                    reg_wrong = _build_reg("other-peer")

                    before_invalid = self._capture_db_state(db_path)
                    invalid_recipients: tuple[object, ...] = (
                        "custom",
                        "Custom",
                        "CUSTOM",
                        "  custom  ",
                        "self",
                        "SELF",
                        "persona:bot",
                        "persona-bot",
                        "Recip-Upper",
                        "foo/bar",
                        "../escape",
                        "a:b",
                        "user@host",
                        "a.b",
                        "-leading",
                        "_leading",
                        "bad name",
                        "",
                        "   ",
                        "a" * 65,
                        123,
                        None,
                    )
                    for idx, bad_recip in enumerate(invalid_recipients):
                        res_bad = reg_owner.call(
                            "kanban_handoff",
                            {
                                "board": SYN_BOARD,
                                "task_id": "t_77000012",
                                "run_id": 1,
                                "request_id": f"req-w7-bad-{mode}-{idx}",
                                "recipient": bad_recip,
                                "report": "decision",
                                "summary": "must reject bad recipient",
                                "completed": "a",
                                "remaining": "b",
                                "next_action": "ack",
                            },
                        )
                        self.assertIs(
                            res_bad["ok"],
                            False,
                            f"Invalid/reserved recipient {bad_recip!r} must be rejected ({mode}): {res_bad!r}",
                        )
                        self.assertEqual(
                            res_bad["code"],
                            "validation_error",
                            (mode, bad_recip, res_bad),
                        )
                    self.assertEqual(
                        self._capture_db_state(db_path),
                        before_invalid,
                        f"Invalid/reserved recipients must leave durable state unchanged ({mode})",
                    )

                    # Also verify OfflineHandoffService directly rejects custom & invalid syntax with unchanged DB.
                    store.sync_task_state(
                        SYN_BOARD, "t2", "t_77000012", 1, "owner-a", "running", "manual:owner-a", None
                    )
                    before_svc = self._capture_db_state(db_path)
                    owner_ctx_t2 = self._make_principal(
                        "owner-a", board_id=SYN_BOARD, tenant_id="t2", task_id="t_77000012"
                    )
                    for idx, bad_direct in enumerate(
                        ("custom", "Custom", "foo/bar", "a:b", "user@host", "a.b", "a" * 65)
                    ):
                        with self.assertRaises(handoff.ValidationError, msg=(mode, bad_direct)):
                            svc.create_handoff(
                                owner_ctx_t2,
                                {
                                    "request_id": f"req-w7-direct-bad-{mode}-{idx}",
                                    "recipient_id": bad_direct,
                                    "report_kind": "decision",
                                    "summary": "direct bad recipient",
                                    "completed": "a",
                                    "remaining": "b",
                                    "next_action": "ack",
                                },
                            )
                    self.assertEqual(self._capture_db_state(db_path), before_svc)

                    # Valid unlisted named recipients ("unlisted_peer-42" and "default") succeed without membership/allowlist!
                    for recip_name, reg_recip in (
                        ("unlisted_peer-42", reg_unlisted),
                        ("default", reg_default),
                    ):
                        res_ok = reg_owner.call(
                            "kanban_handoff",
                            {
                                "board": SYN_BOARD,
                                "task_id": "t_77000012",
                                "run_id": 1,
                                "request_id": f"req-w7-ok-{mode}-{recip_name}",
                                "recipient": recip_name,
                                "report": "decision",
                                "summary": f"valid unlisted {recip_name}",
                                "completed": "a",
                                "remaining": "b",
                                "next_action": "ack",
                            },
                        )
                        self.assertIs(res_ok["ok"], True, (mode, recip_name, res_ok))
                        hid_ok = str(res_ok["persistence"]["handoff_id"])

                        # Wrong recipient refused with unchanged DB; designated recipient ACKs cleanly.
                        before_wrong = self._capture_db_state(db_path)
                        res_wrong = reg_wrong.call(
                            "kanban_ack",
                            {
                                "board": SYN_BOARD,
                                "task_id": "t_77000012",
                                "run_id": 1,
                                "handoff_id": hid_ok,
                            },
                        )
                        self.assertIs(res_wrong["ok"], False, res_wrong)
                        self.assertEqual(res_wrong["code"], "recipient_mismatch")
                        self.assertEqual(self._capture_db_state(db_path), before_wrong)

                        res_ack = reg_recip.call(
                            "kanban_ack",
                            {
                                "board": SYN_BOARD,
                                "task_id": "t_77000012",
                                "run_id": 1,
                                "handoff_id": hid_ok,
                            },
                        )
                        self.assertIs(res_ack["ok"], True, (mode, recip_name, res_ack))
                        self.assertEqual(res_ack["ack"]["acked_by"], recip_name)

                    # Activity opt-in preserved (t1 allowed, t2 denied with unchanged DB).
                    res_p1 = reg_owner.call(
                        "kanban_progress",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_77000011",
                            "run_id": 1,
                            "evidence": f"w7 opt-in t1 {mode}",
                        },
                    )
                    self.assertIs(res_p1["ok"], True, res_p1)
                    before_p2 = self._capture_db_state(db_path)
                    res_p2 = reg_owner.call(
                        "kanban_progress",
                        {
                            "board": SYN_BOARD,
                            "task_id": "t_77000012",
                            "run_id": 1,
                            "evidence": f"w7 opt-out t2 {mode}",
                        },
                    )
                    self.assertIs(res_p2["ok"], False, res_p2)
                    self.assertEqual(self._capture_db_state(db_path), before_p2)

            # Host consent denial still blocks delivery for unlisted recipient.
            ctx_no_consent = _FakeCtx(
                "unlisted_peer-42", role="gateway", injection_allowed=False
            )
            scope_nc = host_policy.PluginScope.capture_at_register(ctx_no_consent)
            sd_cfg = host_policy.SelfDeliveryConfig(
                origin={"platform": "slack", "chat_id": "C09W7V", "profile": "unlisted_peer-42"},
                platform="slack",
                chat_id="C09W7V",
                profile="unlisted_peer-42",
            )
            hd_nc = host_delivery.HostDelivery(
                scope=scope_nc,
                self_delivery=sd_cfg,
                clock=lambda: clock_ts,
                scope_checker=lambda s, **kw: host_policy.ScopeCheckResult(
                    ok=True, reason="ok", owner="unlisted_peer-42"
                ),
            )
            deny_out = hd_nc.deliver(
                watchdog.DeliveryRequest(
                    kind="h1_reminder",
                    board_identity=SYN_BOARD,
                    tenant="t2",
                    task_id="t_77000012",
                    run_id=1,
                    recipient_id="unlisted_peer-42",
                    route=watchdog.VerifiedAssigneeRoute(
                        assignee_id="unlisted_peer-42",
                        route_id="self",
                        channel="inject",
                        authority_verified=True,
                    ),
                    prompt="ignored",
                    send_nonce="f" * 32,
                    handoff_id="h1_000000000000000000000001",
                    attempt_id=1,
                    attempt_number=2,
                    attempt_kind="reminder",
                )
            )
            self.assertEqual(deny_out.status, "route_unavailable")
            self.assertEqual(deny_out.reason, "gateway_injection_not_consented")
            self.assertTrue(deny_out.proven_non_send)
            self.assertEqual(ctx_no_consent.inject_calls, [])

    def test_w7b_01_bare_failed_and_legacy_failed_without_proof_hold_across_reopen_vs_proven_retry(
        self,
    ) -> None:
        """W7b-A: bare record_attempt_result(failed) and legacy failed rows absent sender_attempt_outcomes proof must stay held across fresh DB reopen (+899/+900/repeated reopen) with zero admission/attempts/dispatch; equivalent matching proven non-send permits exact due retry."""
        import handoff
        import watchdog

        def _make_narrow_rt(clock_obj: handoff.SyntheticClock, dispatched_log: list[object]):
            class _NarrowRt:
                has_delivery_sink = True

                def read_clock(self) -> float:
                    return float(clock_obj.now())

                def check_dispatcher_guard(self) -> tuple[bool, str]:
                    return (True, "ok")

                def resolve_verified_route(
                    self,
                    *,
                    expected_assignee: str,
                    board_identity: str,
                    tenant: str | None,
                    task_id: str,
                    run_id: int,
                ):
                    return (
                        watchdog.VerifiedAssigneeRoute(
                            assignee_id=expected_assignee,
                            route_id="self",
                            channel="inject",
                            authority_verified=True,
                        ),
                        "ok",
                    )

                def deliver(self, req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
                    dispatched_log.append(req)
                    return watchdog.DeliveryOutcome(
                        status="accepted",
                        receipt_id=f"r{len(dispatched_log):063d}",
                        send_nonce=req.send_nonce,
                        proven_non_send=False,
                        reason="ok",
                        live_receipt=True,
                    )

            return _NarrowRt()

        def _payload(req_id: str) -> dict[str, object]:
            return {
                "request_id": req_id,
                "recipient_id": SYN_RECIPIENT,
                "report_kind": "decision",
                "summary": f"w7b-a test {req_id}",
                "completed": "step 1",
                "remaining": "step 2",
                "next_action": "ack",
            }

        def _read_producer_rows(db_path: str, hid: str) -> list[tuple[object, ...]]:
            with contextlib.closing(sqlite3.connect(db_path)) as conn:
                rows = conn.execute(
                    """
                    SELECT attempt_id, attempt_number, outcome, proven_non_send
                    FROM sender_attempt_outcomes
                    WHERE handoff_id = ?
                    ORDER BY attempt_number ASC, attempt_id ASC
                    """,
                    (hid,),
                ).fetchall()
            return [tuple(r) for r in rows]

        owner_ctx = self._make_principal(SYN_OWNER, task_id=SYN_TASK_PROG)

        # (a) Bare record_attempt_result(outcome="failed") without producer proof (even with detail="route_unavailable").
        with self.subTest(case="bare_failed_without_proof"):
            db_path = self._db_path("w7b_bare_failed_reopen.sqlite3")
            clock = handoff.SyntheticClock(1_700_600_000)
            store1 = self._open_store(db_path)
            store1.seed_task(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                current_manual_run_id=1,
                owner_id=SYN_OWNER,
                status="running",
                claim_token=f"manual:{SYN_OWNER}",
            )
            svc1 = handoff.OfflineHandoffService(store1, clock)
            created = svc1.create_handoff(owner_ctx, _payload("req-w7b-bare-1"))
            hid = created.handoff_id
            att1_id = created.notification.attempt_id
            assert att1_id is not None

            rec = svc1.record_attempt_result(
                owner_ctx,
                handoff_id=hid,
                attempt_id=att1_id,
                outcome="failed",
                detail="route_unavailable",
            )
            self.assertTrue(rec.applied)
            self.assertEqual(_read_producer_rows(db_path, hid), [])
            store1.close()

            dispatched: list[object] = []

            # Fresh DB reopen: blocked at +899s AND +900s (never retries, zero dispatches).
            store2 = self._open_store(db_path)
            svc2 = handoff.OfflineHandoffService(
                store2, clock, reminder_recipient=SYN_RECIPIENT
            )
            rt2 = watchdog.OfflineH1Runtime(
                service=svc2, principal_resolver=lambda: owner_ctx
            )
            coord2 = watchdog.H1Coordinator()

            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS - 1)  # +899s
            dec_899 = svc2.admit_reminder(owner_ctx, hid)
            clock.advance(1)  # exact +900s
            dec_900 = svc2.admit_reminder(owner_ctx, hid)
            scan_900 = coord2.scan_h1_once(
                _make_narrow_rt(clock, dispatched),
                h1_runtime_provider=lambda: (rt2,),
            )
            atts_after_900 = store2.list_attempts(hid)

            self.assertEqual(rec.status, "unknown")
            self.assertFalse(dec_899.admitted, dec_899)
            self.assertEqual(dec_899.reason, "unresolved_unknown", dec_899)
            self.assertFalse(dec_900.admitted, dec_900)
            self.assertEqual(dec_900.reason, "unresolved_unknown", dec_900)
            self.assertTrue(scan_900["ok"] and scan_900["scanned"], scan_900)
            self.assertEqual(scan_900["admitted"], [])
            self.assertEqual(scan_900["decisions"][hid]["reason"], "unresolved_unknown")
            self.assertEqual(len(atts_after_900), 1)
            self.assertEqual(atts_after_900[0].status, "unknown")
            self.assertEqual(dispatched, [])
            store2.close()

            # Repeated reopen + large clock advance + late producer attempt cannot unlock retry.
            store3 = self._open_store(db_path)
            svc3 = handoff.OfflineHandoffService(
                store3, clock, reminder_recipient=SYN_RECIPIENT
            )
            store3.record_producer_attempt_outcome(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                manual_run_id=1,
                handoff_id=hid,
                attempt_id=att1_id,
                attempt_number=1,
                outcome="failed",
                proven_non_send=True,
                recorded_at=clock.now(),
                detail="late_retroactive_claim",
            )
            clock.advance(10_000)
            dec_rep = svc3.admit_reminder(owner_ctx, hid)
            self.assertFalse(dec_rep.admitted, dec_rep)
            self.assertEqual(dec_rep.reason, "unresolved_unknown", dec_rep)
            scan_rep = watchdog.H1Coordinator().scan_h1_once(
                _make_narrow_rt(clock, dispatched),
                h1_runtime_provider=lambda: (
                    watchdog.OfflineH1Runtime(
                        service=svc3, principal_resolver=lambda: owner_ctx
                    ),
                ),
            )
            self.assertEqual(scan_rep["admitted"], [])
            self.assertEqual(scan_rep["decisions"][hid]["reason"], "unresolved_unknown")
            self.assertEqual(len(store3.list_attempts(hid)), 1)
            self.assertEqual(store3.list_attempts(hid)[0].status, "unknown")
            self.assertEqual(_read_producer_rows(db_path, hid), [(att1_id, 1, "unknown", 0)])
            self.assertEqual(dispatched, [])
            store3.close()

        # (b) Persisted legacy failed row in sender_retry_attempts absent sender_attempt_outcomes proof
        #     (both empty outcomes table AND pre-3A dropped outcomes table).
        for legacy_mode in ("empty_outcomes_table", "pre_3a_missing_outcomes_table"):
            with self.subTest(case=f"legacy_failed_{legacy_mode}"):
                db_path = self._db_path(f"w7b_legacy_{legacy_mode}.sqlite3")
                t0 = 1_700_610_000
                clock = handoff.SyntheticClock(t0)
                store1 = self._open_store(db_path)
                store1.seed_task(
                    board_id=SYN_BOARD,
                    tenant_id=SYN_TENANT,
                    task_id=SYN_TASK_PROG,
                    current_manual_run_id=1,
                    owner_id=SYN_OWNER,
                    status="running",
                    claim_token=f"manual:{SYN_OWNER}",
                )
                svc1 = handoff.OfflineHandoffService(store1, clock)
                created = svc1.create_handoff(
                    owner_ctx, _payload(f"req-w7b-legacy-{legacy_mode}")
                )
                hid = created.handoff_id
                att1_id = created.notification.attempt_id
                assert att1_id is not None
                store1.close()

                # Simulate persisted legacy 'failed' attempt row with NO sender_attempt_outcomes proof.
                with contextlib.closing(sqlite3.connect(db_path)) as raw_conn:
                    raw_conn.execute(
                        """
                        UPDATE sender_retry_attempts
                        SET status = 'failed', resolved_at = ?, outcome_detail = 'legacy_failed'
                        WHERE attempt_id = ?
                        """,
                        (t0, att1_id),
                    )
                    if legacy_mode == "pre_3a_missing_outcomes_table":
                        raw_conn.execute("DROP TABLE sender_attempt_outcomes")
                    else:
                        raw_conn.execute(
                            "DELETE FROM sender_attempt_outcomes WHERE handoff_id = ?",
                            (hid,),
                        )
                    raw_conn.commit()

                dispatched = []
                store2 = self._open_store(db_path)
                svc2 = handoff.OfflineHandoffService(
                    store2, clock, reminder_recipient=SYN_RECIPIENT
                )
                rt2 = watchdog.OfflineH1Runtime(
                    service=svc2, principal_resolver=lambda: owner_ctx
                )
                coord2 = watchdog.H1Coordinator()

                clock.advance(handoff.REMINDER_COOLDOWN_SECONDS - 1)  # +899s
                dec_899 = svc2.admit_reminder(owner_ctx, hid)
                self.assertFalse(dec_899.admitted, dec_899)
                self.assertEqual(dec_899.reason, "unresolved_unknown", dec_899)
                self.assertEqual(len(store2.list_attempts(hid)), 1)
                self.assertEqual(store2.list_attempts(hid)[0].status, "unknown")

                clock.advance(1)  # exact +900s
                dec_900 = svc2.admit_reminder(owner_ctx, hid)
                self.assertFalse(dec_900.admitted, dec_900)
                self.assertEqual(dec_900.reason, "unresolved_unknown", dec_900)
                scan_900 = coord2.scan_h1_once(
                    _make_narrow_rt(clock, dispatched),
                    h1_runtime_provider=lambda: (rt2,),
                )
                self.assertTrue(scan_900["ok"] and scan_900["scanned"], scan_900)
                self.assertEqual(scan_900["admitted"], [])
                self.assertEqual(scan_900["decisions"][hid]["reason"], "unresolved_unknown")
                self.assertEqual(len(store2.list_attempts(hid)), 1)
                self.assertEqual(dispatched, [])
                store2.close()

                # Repeated reopen after +10,000s stays held with zero admission/dispatch.
                store3 = self._open_store(db_path)
                svc3 = handoff.OfflineHandoffService(
                    store3, clock, reminder_recipient=SYN_RECIPIENT
                )
                clock.advance(10_000)
                dec_rep = svc3.admit_reminder(owner_ctx, hid)
                self.assertFalse(dec_rep.admitted, dec_rep)
                self.assertEqual(dec_rep.reason, "unresolved_unknown", dec_rep)
                scan_rep = watchdog.H1Coordinator().scan_h1_once(
                    _make_narrow_rt(clock, dispatched),
                    h1_runtime_provider=lambda: (
                        watchdog.OfflineH1Runtime(
                            service=svc3, principal_resolver=lambda: owner_ctx
                        ),
                    ),
                )
                self.assertEqual(scan_rep["admitted"], [])
                self.assertEqual(scan_rep["decisions"][hid]["reason"], "unresolved_unknown")
                self.assertEqual(len(store3.list_attempts(hid)), 1)
                self.assertEqual(store3.list_attempts(hid)[0].status, "unknown")
                self.assertEqual(dispatched, [])
                store3.close()

        # (c) Positive comparison: otherwise equivalent matching proven non-send permits exact due retry at +900s.
        with self.subTest(case="matching_proven_non_send_permits_due_retry"):
            db_path = self._db_path("w7b_proven_retry_control.sqlite3")
            clock = handoff.SyntheticClock(1_700_620_000)
            store1 = self._open_store(db_path)
            store1.seed_task(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                current_manual_run_id=1,
                owner_id=SYN_OWNER,
                status="running",
                claim_token=f"manual:{SYN_OWNER}",
            )
            svc1 = handoff.OfflineHandoffService(store1, clock)
            created = svc1.create_handoff(owner_ctx, _payload("req-w7b-proven-1"))
            hid = created.handoff_id
            att1_id = created.notification.attempt_id
            assert att1_id is not None

            store1.record_producer_attempt_outcome(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                manual_run_id=1,
                handoff_id=hid,
                attempt_id=att1_id,
                attempt_number=1,
                outcome="failed",
                proven_non_send=True,
                recorded_at=clock.now(),
                detail="route_unavailable",
            )
            rec = svc1.record_attempt_result(
                owner_ctx,
                handoff_id=hid,
                attempt_id=att1_id,
                outcome="failed",
                detail="route_unavailable",
            )
            self.assertTrue(rec.applied)
            self.assertEqual(rec.status, "failed")
            store1.close()

            dispatched = []
            store2 = self._open_store(db_path)
            svc2 = handoff.OfflineHandoffService(
                store2, clock, reminder_recipient=SYN_RECIPIENT
            )
            rt2 = watchdog.OfflineH1Runtime(
                service=svc2, principal_resolver=lambda: owner_ctx
            )
            coord2 = watchdog.H1Coordinator()

            # +899s: cooldown still blocks, zero dispatches.
            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS - 1)
            dec_899 = svc2.admit_reminder(owner_ctx, hid)
            self.assertFalse(dec_899.admitted, dec_899)
            self.assertEqual(dec_899.reason, "cooldown", dec_899)
            self.assertEqual(len(store2.list_attempts(hid)), 1)
            self.assertEqual(dispatched, [])

            # Exact +900s: permits exactly one due retry (attempt #2) and dispatches once.
            clock.advance(1)
            scan_900 = coord2.scan_h1_once(
                _make_narrow_rt(clock, dispatched),
                h1_runtime_provider=lambda: (rt2,),
            )
            self.assertTrue(scan_900["ok"] and scan_900["scanned"], scan_900)
            self.assertEqual(len(scan_900["admitted"]), 1)
            self.assertEqual(scan_900["decisions"][hid]["reason"], "reminder_admitted")
            self.assertEqual(len(dispatched), 1)
            atts = store2.list_attempts(hid)
            self.assertEqual(len(atts), 2)
            self.assertEqual([a.status for a in atts], ["failed", "delivered_unacked"])
            store2.close()

    def test_w7b_02_persisted_failed_with_mismatched_or_conflicting_proof_and_below_cap_att2(
        self,
    ) -> None:
        """W7b-A: persisted failed with 7-key mismatched proof, conflicting/unproven proof, or below-cap attempt #2 bare failed must never retry across reopen."""
        import handoff
        import watchdog

        def _make_narrow_rt(clock_obj: handoff.SyntheticClock, dispatched_log: list[object]):
            class _NarrowRt:
                has_delivery_sink = True

                def read_clock(self) -> float:
                    return float(clock_obj.now())

                def check_dispatcher_guard(self) -> tuple[bool, str]:
                    return (True, "ok")

                def resolve_verified_route(
                    self,
                    *,
                    expected_assignee: str,
                    board_identity: str,
                    tenant: str | None,
                    task_id: str,
                    run_id: int,
                ):
                    return (
                        watchdog.VerifiedAssigneeRoute(
                            assignee_id=expected_assignee,
                            route_id="self",
                            channel="inject",
                            authority_verified=True,
                        ),
                        "ok",
                    )

                def deliver(self, req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
                    dispatched_log.append(req)
                    return watchdog.DeliveryOutcome(
                        status="accepted",
                        receipt_id=f"r{len(dispatched_log):063d}",
                        send_nonce=req.send_nonce,
                        proven_non_send=False,
                        reason="ok",
                        live_receipt=True,
                    )

            return _NarrowRt()

        owner_ctx = self._make_principal(SYN_OWNER, task_id=SYN_TASK_PROG)

        # (a) Persisted 'failed' attempt #1 with ALL 7 individual key mismatches in sender_attempt_outcomes.
        with self.subTest(case="mismatched_7key_proof_on_persisted_failed"):
            db_path = self._db_path("w7b_mismatched_failed.sqlite3")
            t0 = 1_700_630_000
            clock = handoff.SyntheticClock(t0)
            store1 = self._open_store(db_path)
            store1.seed_task(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                current_manual_run_id=1,
                owner_id=SYN_OWNER,
                status="running",
                claim_token=f"manual:{SYN_OWNER}",
            )
            svc1 = handoff.OfflineHandoffService(store1, clock)
            h1 = svc1.create_handoff(
                owner_ctx,
                {
                    "request_id": "req-w7b-mm-1",
                    "recipient_id": SYN_RECIPIENT,
                    "report_kind": "decision",
                    "summary": "mismatch target",
                    "completed": "a",
                    "remaining": "b",
                    "next_action": "ack",
                },
            )
            h2 = svc1.create_handoff(
                owner_ctx,
                {
                    "request_id": "req-w7b-mm-2",
                    "recipient_id": SYN_RECIPIENT,
                    "report_kind": "decision",
                    "summary": "mismatch sibling",
                    "completed": "a",
                    "remaining": "b",
                    "next_action": "ack",
                },
            )
            hid = h1.handoff_id
            att1_id = h1.notification.attempt_id
            assert att1_id is not None

            for mm_board, mm_ten, mm_task, mm_run, mm_hid, mm_aid, mm_num in (
                ("other-board", SYN_TENANT, SYN_TASK_PROG, 1, hid, att1_id, 1),
                (SYN_BOARD, "other-tenant", SYN_TASK_PROG, 1, hid, att1_id, 1),
                (SYN_BOARD, SYN_TENANT, "t_ff888888", 1, hid, att1_id, 1),
                (SYN_BOARD, SYN_TENANT, SYN_TASK_PROG, 2, hid, att1_id, 1),
                (SYN_BOARD, SYN_TENANT, SYN_TASK_PROG, 1, h2.handoff_id, att1_id, 1),
                (SYN_BOARD, SYN_TENANT, SYN_TASK_PROG, 1, hid, att1_id + 555, 1),
                (SYN_BOARD, SYN_TENANT, SYN_TASK_PROG, 1, hid, att1_id, 2),
            ):
                store1.record_producer_attempt_outcome(
                    board_id=mm_board,
                    tenant_id=mm_ten,
                    task_id=mm_task,
                    manual_run_id=mm_run,
                    handoff_id=mm_hid,
                    attempt_id=mm_aid,
                    attempt_number=mm_num,
                    outcome="failed",
                    proven_non_send=True,
                    recorded_at=t0,
                    detail="mismatched_7key",
                )
            store1.close()

            with contextlib.closing(sqlite3.connect(db_path)) as raw_conn:
                raw_conn.execute(
                    """
                    UPDATE sender_retry_attempts
                    SET status = 'failed', resolved_at = ?, outcome_detail = 'persisted_failed'
                    WHERE attempt_id = ?
                    """,
                    (t0, att1_id),
                )
                raw_conn.commit()

            dispatched: list[object] = []
            for reopen_idx in (1, 2):
                store_r = self._open_store(db_path)
                svc_r = handoff.OfflineHandoffService(
                    store_r, clock, reminder_recipient=SYN_RECIPIENT
                )
                if reopen_idx == 1:
                    clock.advance(handoff.REMINDER_COOLDOWN_SECONDS - 1)  # +899s
                    dec_899 = svc_r.admit_reminder(owner_ctx, hid)
                    self.assertFalse(dec_899.admitted, dec_899)
                    self.assertEqual(dec_899.reason, "unresolved_unknown", dec_899)
                    clock.advance(1)  # exact +900s
                else:
                    clock.advance(10_000)

                dec = svc_r.admit_reminder(owner_ctx, hid)
                self.assertFalse(dec.admitted, (reopen_idx, dec))
                self.assertEqual(dec.reason, "unresolved_unknown", (reopen_idx, dec))
                scan = watchdog.H1Coordinator().scan_h1_once(
                    _make_narrow_rt(clock, dispatched),
                    h1_runtime_provider=lambda: (
                        watchdog.OfflineH1Runtime(
                            service=svc_r, principal_resolver=lambda: owner_ctx
                        ),
                    ),
                )
                self.assertEqual(scan["admitted"], [])
                self.assertEqual(scan["decisions"][hid]["reason"], "unresolved_unknown")
                self.assertEqual(len(store_r.list_attempts(hid)), 1)
                self.assertEqual(store_r.list_attempts(hid)[0].status, "unknown")
                self.assertEqual(dispatched, [])
                store_r.close()

        # (b) Persisted 'failed' attempt #1 with conflicting or unproven matching sender_attempt_outcomes row.
        for conf_label, row_outcome, row_proven in (
            ("conflicting_delivered_unacked", "delivered_unacked", 0),
            ("conflicting_unknown", "unknown", 0),
            ("unproven_failed_flag_zero", "failed", 0),
        ):
            with self.subTest(case=f"persisted_failed_{conf_label}"):
                db_path = self._db_path(f"w7b_conf_{conf_label}.sqlite3")
                t0 = 1_700_640_000
                clock = handoff.SyntheticClock(t0)
                store1 = self._open_store(db_path)
                store1.seed_task(
                    board_id=SYN_BOARD,
                    tenant_id=SYN_TENANT,
                    task_id=SYN_TASK_PROG,
                    current_manual_run_id=1,
                    owner_id=SYN_OWNER,
                    status="running",
                    claim_token=f"manual:{SYN_OWNER}",
                )
                svc1 = handoff.OfflineHandoffService(store1, clock)
                created = svc1.create_handoff(
                    owner_ctx,
                    {
                        "request_id": f"req-w7b-conf-{conf_label}",
                        "recipient_id": SYN_RECIPIENT,
                        "report_kind": "decision",
                        "summary": f"conflict {conf_label}",
                        "completed": "a",
                        "remaining": "b",
                        "next_action": "ack",
                    },
                )
                hid = created.handoff_id
                att1_id = created.notification.attempt_id
                assert att1_id is not None
                store1.close()

                with contextlib.closing(sqlite3.connect(db_path)) as raw_conn:
                    raw_conn.execute(
                        """
                        UPDATE sender_retry_attempts
                        SET status = 'failed', resolved_at = ?, outcome_detail = 'persisted_failed'
                        WHERE attempt_id = ?
                        """,
                        (t0, att1_id),
                    )
                    raw_conn.execute(
                        """
                        INSERT INTO sender_attempt_outcomes (
                            board_id, tenant_id, task_id, manual_run_id, handoff_id,
                            attempt_id, attempt_number, outcome, proven_non_send,
                            recorded_at, outcome_detail
                        ) VALUES (?, ?, ?, 1, ?, ?, 1, ?, ?, ?, ?)
                        """,
                        (
                            SYN_BOARD,
                            SYN_TENANT,
                            SYN_TASK_PROG,
                            hid,
                            att1_id,
                            row_outcome,
                            row_proven,
                            t0,
                            conf_label,
                        ),
                    )
                    raw_conn.commit()

                dispatched = []
                for reopen_idx in (1, 2):
                    store_r = self._open_store(db_path)
                    svc_r = handoff.OfflineHandoffService(
                        store_r, clock, reminder_recipient=SYN_RECIPIENT
                    )
                    clock.advance(handoff.REMINDER_COOLDOWN_SECONDS if reopen_idx == 1 else 10_000)
                    dec = svc_r.admit_reminder(owner_ctx, hid)
                    self.assertFalse(dec.admitted, (conf_label, reopen_idx, dec))
                    self.assertEqual(dec.reason, "unresolved_unknown")
                    scan = watchdog.H1Coordinator().scan_h1_once(
                        _make_narrow_rt(clock, dispatched),
                        h1_runtime_provider=lambda: (
                            watchdog.OfflineH1Runtime(
                                service=svc_r, principal_resolver=lambda: owner_ctx
                            ),
                        ),
                    )
                    self.assertEqual(scan["admitted"], [])
                    self.assertEqual(scan["decisions"][hid]["reason"], "unresolved_unknown")
                    self.assertEqual(len(store_r.list_attempts(hid)), 1)
                    self.assertEqual(store_r.list_attempts(hid)[0].status, "unknown")
                    self.assertEqual(dispatched, [])
                    store_r.close()

        # (c) Below-cap attempt #2 bare failed (after genuine proven #1) holds across reopen (+899/+900/repeated).
        with self.subTest(case="below_cap_attempt2_bare_failed_holds_across_reopen"):
            db_path = self._db_path("w7b_att2_bare_failed.sqlite3")
            clock = handoff.SyntheticClock(1_700_650_000)
            store1 = self._open_store(db_path)
            store1.seed_task(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                current_manual_run_id=1,
                owner_id=SYN_OWNER,
                status="running",
                claim_token=f"manual:{SYN_OWNER}",
            )
            svc1 = handoff.OfflineHandoffService(store1, clock)
            created = svc1.create_handoff(
                owner_ctx,
                {
                    "request_id": "req-w7b-att2-bare",
                    "recipient_id": SYN_RECIPIENT,
                    "report_kind": "decision",
                    "summary": "below-cap att2 bare failed",
                    "completed": "a",
                    "remaining": "b",
                    "next_action": "ack",
                },
            )
            hid = created.handoff_id
            att1_id = created.notification.attempt_id
            assert att1_id is not None

            # Attempt #1 genuinely proven non-send -> attempt #2 admitted at +900s (below cap=3).
            store1.record_producer_attempt_outcome(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                manual_run_id=1,
                handoff_id=hid,
                attempt_id=att1_id,
                attempt_number=1,
                outcome="failed",
                proven_non_send=True,
                recorded_at=clock.now(),
                detail="route_unavailable",
            )
            svc1.record_attempt_result(
                owner_ctx,
                handoff_id=hid,
                attempt_id=att1_id,
                outcome="failed",
                detail="route_unavailable",
            )
            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS)
            att2 = svc1.admit_reminder(owner_ctx, hid)
            self.assertTrue(att2.admitted and att2.attempt_number == 2, att2)
            assert att2.attempt_id is not None

            # Bare failed on attempt #2 WITHOUT producer proof -> must settle as unknown & hold across reopen!
            rec2 = svc1.record_attempt_result(
                owner_ctx,
                handoff_id=hid,
                attempt_id=att2.attempt_id,
                outcome="failed",
                detail="bare_att2_fail",
            )
            self.assertTrue(rec2.applied)
            store1.close()

            dispatched = []
            for reopen_idx in (1, 2):
                store_r = self._open_store(db_path)
                svc_r = handoff.OfflineHandoffService(
                    store_r, clock, reminder_recipient=SYN_RECIPIENT
                )
                d899 = None
                if reopen_idx == 1:
                    clock.advance(handoff.REMINDER_COOLDOWN_SECONDS - 1)
                    d899 = svc_r.admit_reminder(owner_ctx, hid)
                    clock.advance(1)
                else:
                    clock.advance(10_000)

                dec = svc_r.admit_reminder(owner_ctx, hid)
                scan = watchdog.H1Coordinator().scan_h1_once(
                    _make_narrow_rt(clock, dispatched),
                    h1_runtime_provider=lambda: (
                        watchdog.OfflineH1Runtime(
                            service=svc_r, principal_resolver=lambda: owner_ctx
                        ),
                    ),
                )
                atts = store_r.list_attempts(hid)
                self.assertEqual(rec2.status, "unknown")
                if d899 is not None:
                    self.assertFalse(d899.admitted, d899)
                    self.assertEqual(d899.reason, "unresolved_unknown")
                self.assertFalse(dec.admitted, (reopen_idx, dec))
                self.assertEqual(dec.reason, "unresolved_unknown")
                self.assertEqual(scan["admitted"], [])
                self.assertEqual(scan["decisions"][hid]["reason"], "unresolved_unknown")
                self.assertEqual(len(atts), 2)
                self.assertEqual([a.status for a in atts], ["failed", "unknown"])
                self.assertEqual(dispatched, [])
                store_r.close()

    def test_w7c_preallocated_future_attempt_proof_rejected_and_controls(self) -> None:
        """W7c-A: reject orphan producer proof for unallocated future attempt #2 before admission so interrupted #2 stays held across reopen; genuine post-admission proof retries with cooldown/cap/sent-count/idempotence/conflicts preserved."""
        import handoff
        import watchdog

        def _make_narrow_rt(clock_obj: handoff.SyntheticClock, dispatched_log: list[object]):
            class _NarrowRt:
                has_delivery_sink = True

                def read_clock(self) -> float:
                    return float(clock_obj.now())

                def check_dispatcher_guard(self) -> tuple[bool, str]:
                    return (True, "ok")

                def resolve_verified_route(
                    self,
                    *,
                    expected_assignee: str,
                    board_identity: str,
                    tenant: str | None,
                    task_id: str,
                    run_id: int,
                ):
                    return (
                        watchdog.VerifiedAssigneeRoute(
                            assignee_id=expected_assignee,
                            route_id="self",
                            channel="inject",
                            authority_verified=True,
                        ),
                        "ok",
                    )

                def deliver(self, req: watchdog.DeliveryRequest) -> watchdog.DeliveryOutcome:
                    dispatched_log.append(req)
                    return watchdog.DeliveryOutcome(
                        status="accepted",
                        receipt_id=f"r{len(dispatched_log):063d}",
                        send_nonce=req.send_nonce,
                        proven_non_send=False,
                        reason="ok",
                        live_receipt=True,
                    )

            return _NarrowRt()

        def _read_producer_rows(db_path: str, hid: str) -> list[tuple[object, ...]]:
            with contextlib.closing(sqlite3.connect(db_path)) as conn:
                rows = conn.execute(
                    """
                    SELECT attempt_id, attempt_number, outcome, proven_non_send
                    FROM sender_attempt_outcomes
                    WHERE handoff_id = ?
                    ORDER BY attempt_number ASC, attempt_id ASC
                    """,
                    (hid,),
                ).fetchall()
            return [tuple(r) for r in rows]

        owner_ctx = self._make_principal(SYN_OWNER, task_id=SYN_TASK_PROG)

        def _seed_proven_att1(db_name: str, req_id: str, t0: int):
            db_path = self._db_path(db_name)
            clock = handoff.SyntheticClock(t0)
            store1 = self._open_store(db_path)
            store1.seed_task(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                current_manual_run_id=1,
                owner_id=SYN_OWNER,
                status="running",
                claim_token=f"manual:{SYN_OWNER}",
            )
            svc1 = handoff.OfflineHandoffService(store1, clock)
            created = svc1.create_handoff(
                owner_ctx,
                {
                    "request_id": req_id,
                    "recipient_id": SYN_RECIPIENT,
                    "report_kind": "decision",
                    "summary": f"w7c test {req_id}",
                    "completed": "step 1",
                    "remaining": "step 2",
                    "next_action": "ack",
                },
            )
            hid = created.handoff_id
            att1_id = created.notification.attempt_id
            assert att1_id is not None
            rec_p1 = store1.record_producer_attempt_outcome(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                manual_run_id=1,
                handoff_id=hid,
                attempt_id=att1_id,
                attempt_number=1,
                outcome="failed",
                proven_non_send=True,
                recorded_at=clock.now(),
                detail="route_unavailable",
            )
            self.assertTrue(rec_p1)
            res1 = svc1.record_attempt_result(
                owner_ctx,
                handoff_id=hid,
                attempt_id=att1_id,
                outcome="failed",
                detail="route_unavailable",
            )
            self.assertTrue(res1.applied and res1.status == "failed", res1)
            return db_path, clock, store1, svc1, hid, att1_id

        # (a) Pre-allocated future attempt #2 proof reported before admission must be rejected:
        #     interrupted #2 without any actual result stays held across reopen and later due scan.
        with self.subTest(case="preallocated_future_attempt2_orphan_rejected"):
            db_path, clock, store1, svc1, hid, att1_id = _seed_proven_att1(
                "w7c_prealloc_future_att2.sqlite3", "req-w7c-prealloc", 1_700_660_000
            )
            future_att2_id = att1_id + 1
            orphan_recorded = store1.record_producer_attempt_outcome(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                manual_run_id=1,
                handoff_id=hid,
                attempt_id=future_att2_id,
                attempt_number=2,
                outcome="failed",
                proven_non_send=True,
                recorded_at=clock.now(),
                detail="preallocated_future_att2",
            )
            rows_before_admit = _read_producer_rows(db_path, hid)

            # Admit #2 at +900s (collides with predicted future id/number), then interrupt without any actual result.
            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS)
            att2 = svc1.admit_reminder(owner_ctx, hid)
            self.assertTrue(att2.admitted and att2.attempt_number == 2, att2)
            self.assertEqual(att2.attempt_id, future_att2_id)
            store1.close()

            # Reopen and observe recovery and later due scan without any prior assertion masking behavior.
            dispatched: list[object] = []
            store2 = self._open_store(db_path)
            svc2 = handoff.OfflineHandoffService(
                store2, clock, reminder_recipient=SYN_RECIPIENT
            )
            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS - 1)  # +899s after #2 admission
            dec_recover = svc2.admit_reminder(owner_ctx, hid)
            atts_after_recover = store2.list_attempts(hid)

            clock.advance(1)  # exact +900s due boundary after #2 admission
            scan_due = watchdog.H1Coordinator().scan_h1_once(
                _make_narrow_rt(clock, dispatched),
                h1_runtime_provider=lambda: (
                    watchdog.OfflineH1Runtime(
                        service=svc2, principal_resolver=lambda: owner_ctx
                    ),
                ),
            )
            dec_due = svc2.admit_reminder(owner_ctx, hid)
            atts_after_due = store2.list_attempts(hid)
            rows_final = _read_producer_rows(db_path, hid)
            store2.close()

            self.assertFalse(orphan_recorded)
            self.assertEqual(rows_before_admit, [(att1_id, 1, "failed", 1)])
            self.assertEqual(rows_final, [(att1_id, 1, "failed", 1)])
            self.assertFalse(dec_recover.admitted, dec_recover)
            self.assertEqual(dec_recover.reason, "in_flight", dec_recover)
            self.assertEqual([a.status for a in atts_after_recover], ["failed", "in_flight"])
            self.assertTrue(scan_due["ok"] and scan_due["scanned"], scan_due)
            self.assertEqual(scan_due["admitted"], [])
            self.assertEqual(scan_due["decisions"][hid]["reason"], "in_flight")
            self.assertFalse(dec_due.admitted, dec_due)
            self.assertEqual(dec_due.reason, "in_flight", dec_due)
            self.assertEqual(len(atts_after_due), 2)
            self.assertEqual([a.status for a in atts_after_due], ["failed", "in_flight"])
            self.assertEqual(dispatched, [])

        # (b) Positive comparison: genuine exact producer proof AFTER #2 admission allows due retry #3,
        #     preserving cooldown (+899/+900), sent count, settled idempotence, and attempt cap.
        with self.subTest(case="genuine_post_admission_att2_proof_allows_due_retry_and_controls"):
            db_path, clock, store1, svc1, hid, att1_id = _seed_proven_att1(
                "w7c_genuine_att2_retry.sqlite3", "req-w7c-genuine", 1_700_661_000
            )
            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS)
            att2 = svc1.admit_reminder(owner_ctx, hid)
            self.assertTrue(att2.admitted and att2.attempt_number == 2, att2)
            assert att2.attempt_id is not None

            rec_p2 = store1.record_producer_attempt_outcome(
                board_id=SYN_BOARD,
                tenant_id=SYN_TENANT,
                task_id=SYN_TASK_PROG,
                manual_run_id=1,
                handoff_id=hid,
                attempt_id=att2.attempt_id,
                attempt_number=2,
                outcome="failed",
                proven_non_send=True,
                recorded_at=clock.now(),
                detail="genuine_non_send_after_admit",
            )
            self.assertTrue(rec_p2)
            # Duplicate identical producer signal is idempotent without poisoning.
            self.assertFalse(
                store1.record_producer_attempt_outcome(
                    board_id=SYN_BOARD,
                    tenant_id=SYN_TENANT,
                    task_id=SYN_TASK_PROG,
                    manual_run_id=1,
                    handoff_id=hid,
                    attempt_id=att2.attempt_id,
                    attempt_number=2,
                    outcome="failed",
                    proven_non_send=True,
                    recorded_at=clock.now(),
                    detail="duplicate_same_signal",
                )
            )
            # Interrupt before record_attempt_result settles #2.
            store1.close()

            dispatched = []
            store2 = self._open_store(db_path)
            svc2 = handoff.OfflineHandoffService(
                store2, clock, reminder_recipient=SYN_RECIPIENT
            )
            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS - 1)  # +899s
            dec_899 = svc2.admit_reminder(owner_ctx, hid)
            self.assertFalse(dec_899.admitted, dec_899)
            self.assertEqual(dec_899.reason, "cooldown", dec_899)
            self.assertEqual([a.status for a in store2.list_attempts(hid)], ["failed", "failed"])
            self.assertEqual(dispatched, [])

            clock.advance(1)  # exact +900s
            scan_900 = watchdog.H1Coordinator().scan_h1_once(
                _make_narrow_rt(clock, dispatched),
                h1_runtime_provider=lambda: (
                    watchdog.OfflineH1Runtime(
                        service=svc2, principal_resolver=lambda: owner_ctx
                    ),
                ),
            )
            self.assertTrue(scan_900["ok"] and scan_900["scanned"], scan_900)
            self.assertEqual(len(scan_900["admitted"]), 1)
            self.assertEqual(len(dispatched), 1)
            self.assertEqual(dispatched[0].attempt_number, 3)
            atts_after_3 = store2.list_attempts(hid)
            self.assertEqual(len(atts_after_3), 3)
            self.assertEqual([a.status for a in atts_after_3], ["failed", "failed", "delivered_unacked"])

            # Settled idempotence on #3 and attempt_cap enforcement at next due boundary.
            self.assertFalse(
                store2.record_producer_attempt_outcome(
                    board_id=SYN_BOARD,
                    tenant_id=SYN_TENANT,
                    task_id=SYN_TASK_PROG,
                    manual_run_id=1,
                    handoff_id=hid,
                    attempt_id=atts_after_3[2].attempt_id,
                    attempt_number=3,
                    outcome="delivered_unacked",
                    proven_non_send=False,
                    recorded_at=clock.now(),
                    detail="settled_idempotent_replay",
                )
            )
            self.assertEqual(store2.list_attempts(hid)[2].status, "delivered_unacked")

            clock.advance(handoff.REMINDER_COOLDOWN_SECONDS)
            dec_cap = svc2.admit_reminder(owner_ctx, hid)
            self.assertFalse(dec_cap.admitted, dec_cap)
            self.assertEqual(dec_cap.reason, "attempt_cap", dec_cap)
            self.assertEqual(len(dispatched), 1)
            self.assertEqual(len(store2.list_attempts(hid)), 3)
            store2.close()

        # (c) Contradictory producer signals on existing admitted #2 in both orders poison to unknown across reopen.
        for label, first_sig, second_sig in (
            ("failed_then_sent", ("failed", True), ("delivered_unacked", False)),
            ("sent_then_failed", ("delivered_unacked", False), ("failed", True)),
        ):
            with self.subTest(case=f"admitted_att2_conflict_{label}"):
                db_path, clock, store1, svc1, hid, att1_id = _seed_proven_att1(
                    f"w7c_conflict_{label}.sqlite3", f"req-w7c-conf-{label}", 1_700_662_000
                )
                clock.advance(handoff.REMINDER_COOLDOWN_SECONDS)
                att2 = svc1.admit_reminder(owner_ctx, hid)
                self.assertTrue(att2.admitted and att2.attempt_number == 2, att2)
                assert att2.attempt_id is not None

                self.assertTrue(
                    store1.record_producer_attempt_outcome(
                        board_id=SYN_BOARD,
                        tenant_id=SYN_TENANT,
                        task_id=SYN_TASK_PROG,
                        manual_run_id=1,
                        handoff_id=hid,
                        attempt_id=att2.attempt_id,
                        attempt_number=2,
                        outcome=first_sig[0],
                        proven_non_send=first_sig[1],
                        recorded_at=clock.now(),
                        detail="first_sig",
                    )
                )
                self.assertFalse(
                    store1.record_producer_attempt_outcome(
                        board_id=SYN_BOARD,
                        tenant_id=SYN_TENANT,
                        task_id=SYN_TASK_PROG,
                        manual_run_id=1,
                        handoff_id=hid,
                        attempt_id=att2.attempt_id,
                        attempt_number=2,
                        outcome=second_sig[0],
                        proven_non_send=second_sig[1],
                        recorded_at=clock.now(),
                        detail="second_sig",
                    )
                )
                store1.close()

                dispatched = []
                store2 = self._open_store(db_path)
                svc2 = handoff.OfflineHandoffService(
                    store2, clock, reminder_recipient=SYN_RECIPIENT
                )
                clock.advance(handoff.REMINDER_COOLDOWN_SECONDS)
                dec = svc2.admit_reminder(owner_ctx, hid)
                scan = watchdog.H1Coordinator().scan_h1_once(
                    _make_narrow_rt(clock, dispatched),
                    h1_runtime_provider=lambda: (
                        watchdog.OfflineH1Runtime(
                            service=svc2, principal_resolver=lambda: owner_ctx
                        ),
                    ),
                )
                atts = store2.list_attempts(hid)
                self.assertFalse(dec.admitted, dec)
                self.assertEqual(dec.reason, "unresolved_unknown", dec)
                self.assertEqual(scan["admitted"], [])
                self.assertEqual(scan["decisions"][hid]["reason"], "unresolved_unknown")
                self.assertEqual([a.status for a in atts], ["failed", "unknown"])
                self.assertEqual(
                    _read_producer_rows(db_path, hid),
                    [(att1_id, 1, "failed", 1), (att2.attempt_id, 2, "unknown", 0)],
                )
                self.assertEqual(dispatched, [])
                store2.close()

    def test_cr248_manual_heartbeat_refreshed_inspection_uses_post_resolver_clock(
        self,
    ) -> None:
        """CR248/5069936616: lazy heartbeat resolver runs once after owner/run/persona guards and uses post-resolver service clock for validation, storage, and result while preserving direct inspection and future rejection."""
        from unittest.mock import patch

        import handoff
        import watchdog

        # (a) Meaningful clock advancement during lock wait AND during lazy resolution with genuine issued inspection.
        db_path = self._db_path("cr248_heartbeat_post_resolver_clock.sqlite3")
        store = self._open_store(db_path)
        store.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_HB,
            current_manual_run_id=1,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="claim-cr248-hb",
            eligible_recipients=(SYN_RECIPIENT,),
            personas=(SYN_PERSONA, "registered-persona-bot"),
        )
        t0 = 1_700_680_000
        clock = handoff.SyntheticClock(t0)
        svc = handoff.OfflineHandoffService(store, clock)
        owner_ctx = self._make_principal(SYN_OWNER, task_id=SYN_TASK_HB, manual_run_id=1)

        refreshed_slot: list[object] = [None]
        resolver_calls = [0]
        wait_triggered = [False]
        orig_tx = store.transaction

        @contextlib.contextmanager
        def _waiting_tx(*, write: bool):
            if write and not wait_triggered[0]:
                wait_triggered[0] = True
                # Advance clock during write-lock wait and mint a genuine refreshed inspection at t_wait > t0.
                clock.advance(45)
                refreshed_slot[0] = svc.inspect_task_for_heartbeat(
                    owner_ctx, summary="refreshed during write lock wait"
                )
            with orig_tx(write=write) as cur:
                yield cur

        def _lazy_resolver():
            resolver_calls[0] += 1
            # Advance clock again during inspection resolution itself (t_wait -> t_resolved).
            clock.advance(30)
            item = refreshed_slot[0]
            refreshed_slot[0] = None
            return item

        runtime = watchdog.OfflineH1Runtime(
            service=svc,
            principal_resolver=lambda: owner_ctx,
            inspection_resolver=_lazy_resolver,
        )
        ctx = _SyntheticPluginContext()
        watchdog.register_h1_tools(ctx, offline_runtime=runtime)

        hb_args = {
            "board": SYN_BOARD,
            "task_id": SYN_TASK_HB,
            "run_id": 1,
            "note": "alive after refreshed inspection",
        }
        with patch.object(store, "transaction", side_effect=_waiting_tx):
            res = ctx.call("kanban_manual_heartbeat", hb_args)

        t_wait = t0 + 45
        t_resolved = t0 + 75
        self.assertIs(res["ok"], True, res)
        self.assertEqual(resolver_calls[0], 1)
        self.assertIsNone(refreshed_slot[0])
        hb = res["heartbeat"]
        self.assertIs(hb["recorded"], True)
        self.assertEqual(hb["heartbeat_count"], 1)
        self.assertEqual(hb["inspected_at"], t_wait)
        self.assertEqual(hb["recorded_at"], t_resolved)
        self.assertEqual(hb["progress_seq"], 0)
        self.assertIs(hb["advances_progress"], False)
        self.assertIs(hb["implies_ack"], False)
        self.assertIs(hb["renews_ttl"], False)

        # Verify durable count and post-resolver timestamp on a fresh reopen.
        reopen_check = self._open_store(db_path)
        snap1 = reopen_check.get_task_snapshot(
            board_id=SYN_BOARD, tenant_id=SYN_TENANT, task_id=SYN_TASK_HB
        )
        self.assertEqual(snap1.manual_heartbeat_count, 1)
        self.assertEqual(snap1.last_manual_heartbeat_at, t_resolved)
        reopen_check.close()

        # (b) Direct _record_manual_heartbeat with before_write wait advancement AND resolver advancement.
        wait2_triggered = [False]
        slot2: list[object] = [None]
        resolver2_calls = [0]

        @contextlib.contextmanager
        def _waiting_tx_2(*, write: bool):
            if write and not wait2_triggered[0]:
                wait2_triggered[0] = True
                clock.advance(20)
                slot2[0] = svc.inspect_task_for_heartbeat(
                    owner_ctx, summary="refreshed before second write"
                )
            with orig_tx(write=write) as cur:
                yield cur

        def _before_write_advance(_cur) -> None:
            clock.advance(25)

        def _resolver2():
            resolver2_calls[0] += 1
            clock.advance(15)
            item = slot2[0]
            slot2[0] = None
            return item

        with patch.object(store, "transaction", side_effect=_waiting_tx_2):
            res2 = svc._record_manual_heartbeat(
                owner_ctx,
                inspection_resolver=_resolver2,
                note="second lazy heartbeat",
                before_write=_before_write_advance,
            )

        t_insp2 = t_resolved + 20
        t_rec2 = t_resolved + 60
        self.assertTrue(res2.recorded)
        self.assertEqual(resolver2_calls[0], 1)
        self.assertEqual(res2.heartbeat_count, 2)
        self.assertEqual(res2.inspected_at, t_insp2)
        self.assertEqual(res2.recorded_at, t_rec2)
        snap2 = store.get_task_snapshot(
            board_id=SYN_BOARD, tenant_id=SYN_TENANT, task_id=SYN_TASK_HB
        )
        self.assertEqual(snap2.manual_heartbeat_count, 2)
        self.assertEqual(snap2.last_manual_heartbeat_at, t_rec2)

        # (c) Owner, stale-run, and registered-persona guard refusals must NOT consume lazy resolver or mutate DB.
        store.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_VAL,
            current_manual_run_id=2,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="claim-cr248-guard",
            eligible_recipients=(SYN_RECIPIENT,),
            personas=(SYN_PERSONA, "registered-persona-bot"),
        )
        owner_run2 = self._make_principal(SYN_OWNER, task_id=SYN_TASK_VAL, manual_run_id=2)
        owner_run1 = self._make_principal(SYN_OWNER, task_id=SYN_TASK_VAL, manual_run_id=1)
        other_run2 = self._make_principal(SYN_OTHER, task_id=SYN_TASK_VAL, manual_run_id=2)
        reg_persona_run2 = self._make_principal(
            "registered-persona-bot", task_id=SYN_TASK_VAL, manual_run_id=2
        )

        guarded_insp = svc.inspect_task_for_heartbeat(
            owner_run2, summary="unconsumed until guards pass"
        )
        guarded_slot: list[object] = [guarded_insp]
        guarded_calls = [0]
        active_principal = [owner_run1]

        def _guarded_resolver():
            guarded_calls[0] += 1
            item = guarded_slot[0]
            guarded_slot[0] = None
            return item

        rt_guard = watchdog.OfflineH1Runtime(
            service=svc,
            principal_resolver=lambda: active_principal[0],
            inspection_resolver=_guarded_resolver,
        )
        ctx_guard = _SyntheticPluginContext()
        watchdog.register_h1_tools(ctx_guard, offline_runtime=rt_guard)

        before_guards = self._capture_db_state(db_path)

        # Stale run refusal -> resolver not consumed.
        active_principal[0] = owner_run1
        res_stale = ctx_guard.call(
            "kanban_manual_heartbeat",
            {"board": SYN_BOARD, "task_id": SYN_TASK_VAL, "run_id": 1, "note": "stale"},
        )
        self.assertIs(res_stale["ok"], False)
        self.assertEqual(res_stale["code"], "stale_run")
        self.assertEqual(guarded_calls[0], 0)
        self.assertIs(guarded_slot[0], guarded_insp)

        # Wrong owner refusal -> resolver not consumed.
        active_principal[0] = other_run2
        res_other = ctx_guard.call(
            "kanban_manual_heartbeat",
            {"board": SYN_BOARD, "task_id": SYN_TASK_VAL, "run_id": 2, "note": "wrong owner"},
        )
        self.assertIs(res_other["ok"], False)
        self.assertEqual(res_other["code"], "unauthorized")
        self.assertEqual(guarded_calls[0], 0)
        self.assertIs(guarded_slot[0], guarded_insp)

        # In-transaction registered persona refusal -> resolver not consumed.
        active_principal[0] = reg_persona_run2
        res_persona = ctx_guard.call(
            "kanban_manual_heartbeat",
            {"board": SYN_BOARD, "task_id": SYN_TASK_VAL, "run_id": 2, "note": "persona"},
        )
        self.assertIs(res_persona["ok"], False)
        self.assertEqual(res_persona["code"], "validation_error")
        self.assertEqual(guarded_calls[0], 0)
        self.assertIs(guarded_slot[0], guarded_insp)
        self.assertEqual(self._capture_db_state(db_path), before_guards)

        # Rightful owner + current run now consumes the unconsumed single-use slot ONCE.
        clock.advance(12)
        t_guard_ok = clock.now()
        active_principal[0] = owner_run2
        res_ok_after_guards = ctx_guard.call(
            "kanban_manual_heartbeat",
            {"board": SYN_BOARD, "task_id": SYN_TASK_VAL, "run_id": 2, "note": "owner ok"},
        )
        self.assertIs(res_ok_after_guards["ok"], True, res_ok_after_guards)
        self.assertEqual(guarded_calls[0], 1)
        self.assertIsNone(guarded_slot[0])
        self.assertEqual(res_ok_after_guards["heartbeat"]["heartbeat_count"], 1)
        self.assertEqual(res_ok_after_guards["heartbeat"]["recorded_at"], t_guard_ok)
        self.assertEqual(res_ok_after_guards["heartbeat"]["inspected_at"], guarded_insp.inspected_at)

        # (d) Direct record_manual_heartbeat with injected clock is preserved.
        clock.advance(17)
        direct_insp = svc.inspect_task_for_heartbeat(owner_run2, summary="direct check")
        clock.advance(9)
        t_direct = clock.now()
        direct_res = svc.record_manual_heartbeat(
            owner_run2, inspection=direct_insp, note="direct injected clock"
        )
        self.assertTrue(direct_res.recorded)
        self.assertEqual(direct_res.heartbeat_count, 2)
        self.assertEqual(direct_res.recorded_at, t_direct)
        self.assertEqual(direct_res.inspected_at, direct_insp.inspected_at)
        snap_direct = store.get_task_snapshot(
            board_id=SYN_BOARD, tenant_id=SYN_TENANT, task_id=SYN_TASK_VAL
        )
        self.assertEqual(snap_direct.manual_heartbeat_count, 2)
        self.assertEqual(snap_direct.last_manual_heartbeat_at, t_direct)

        # (e) Real future inspection fails closed with ZERO DB write on both lazy-resolver and direct paths.
        skew_db_path = self._db_path("cr248_heartbeat_real_future.sqlite3")
        skew_store = self._open_store(skew_db_path)
        skew_store.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_HB,
            current_manual_run_id=1,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="claim-cr248-future",
        )

        class _SkewableClock:
            def __init__(self, initial: int) -> None:
                self._now = initial

            def now(self) -> int:
                return self._now

            def set(self, value: int) -> None:
                self._now = value

        skew_clock = _SkewableClock(t0 + 500)
        skew_svc = handoff.OfflineHandoffService(skew_store, skew_clock)
        # Issue a genuinely service-issued inspection at t0 + 500, then wind service clock back to t0 + 400
        # so the inspection is genuinely in the future relative to post-resolver service clock.
        genuine_future_insp = skew_svc.inspect_task_for_heartbeat(
            owner_ctx, summary="genuinely issued ahead of skewed clock"
        )
        skew_clock.set(t0 + 400)
        before_future = self._capture_db_state(skew_db_path)

        # Lazy-resolver path rejects genuinely issued future inspection with no write.
        future_resolver_calls = [0]

        def _future_resolver():
            future_resolver_calls[0] += 1
            return genuine_future_insp

        rt_future = watchdog.OfflineH1Runtime(
            service=skew_svc,
            principal_resolver=lambda: owner_ctx,
            inspection_resolver=_future_resolver,
        )
        ctx_future = _SyntheticPluginContext()
        watchdog.register_h1_tools(ctx_future, offline_runtime=rt_future)
        res_future_lazy = ctx_future.call("kanban_manual_heartbeat", hb_args)
        self.assertIs(res_future_lazy["ok"], False)
        self.assertEqual(res_future_lazy["code"], "validation_error")
        self.assertIn("future", str(res_future_lazy["error"]).lower())
        self.assertEqual(future_resolver_calls[0], 1)
        self.assertEqual(self._capture_db_state(skew_db_path), before_future)

        # Direct path also rejects genuinely issued future inspection with no write.
        with self.assertRaisesRegex(handoff.ValidationError, "future"):
            skew_svc.record_manual_heartbeat(
                owner_ctx, inspection=genuine_future_insp, note="direct future"
            )
        self.assertEqual(self._capture_db_state(skew_db_path), before_future)
        snap_future = skew_store.get_task_snapshot(
            board_id=SYN_BOARD, tenant_id=SYN_TENANT, task_id=SYN_TASK_HB
        )
        self.assertEqual(snap_future.manual_heartbeat_count, 0)
        self.assertIsNone(snap_future.last_manual_heartbeat_at)


if __name__ == "__main__":
    unittest.main()
