"""Offline H1 integration tests for hermes-kanban-manual (stdlib Python only).

Distinction between static and runtime checks:
- Manifest (`plugin.yaml`) and entrypoint (`__init__.py`) checks are static only
  because `__init__.py` imports host `hermes_cli.*` modules at top level.
- Handler and single-scan reminder behavior is measured directly against the
  separable real product registration (`watchdog.register_h1_tools`) backed by
  the accepted `handoff.OfflineHandoffService` and disposable synthetic SQLite
  fixtures under `TMPDIR`.
- No host registration, live authority, or real delivery receipt is claimed.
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

SYN_BOARD = "board-syn-alpha"
SYN_TENANT = "tenant-syn-01"
SYN_TASK_ACK = "t_aa000001"
SYN_TASK_REM = "t_bb000002"
SYN_TASK_HOLD = "t_cc000003"
SYN_TASK_NO_SCAN_GRANT = "t_dd000004"

SYN_OWNER = "principal-owner-syn"
SYN_RECIPIENT = "principal-recip-syn"
SYN_OTHER = "principal-other-syn"
SYN_PERSONA = "persona-syn-01"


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

    def call(self, tool_name: str, args: dict[str, object]) -> dict[str, object]:
        entry = self.tools[tool_name]
        handler = entry["handler"]
        assert callable(handler)
        raw = handler(args)
        assert isinstance(raw, str), f"{tool_name} must return a JSON string"
        parsed = json.loads(raw)
        assert isinstance(parsed, dict)
        return parsed


class H1OfflineIntegrationTests(unittest.TestCase):
    """Offline integration suite for the H1 registration and reminder slice."""

    def setUp(self) -> None:
        tmpdir_env = os.environ.get("TMPDIR")
        self.assertTrue(
            tmpdir_env,
            "TMPDIR must be set for disposable SQLite fixtures",
        )
        self._tmp = tempfile.TemporaryDirectory(dir=tmpdir_env, prefix="h1int_")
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

    def test_01_manifest_preserves_controls_and_declares_h1_tools(self) -> None:
        """Static manifest check BEFORE any new module import."""
        tools = _parse_manifest_provides_tools(MANIFEST_PATH)

        # First verify existing manual controls remain intact and native heartbeat is untouched.
        for control in ("kanban_start", "kanban_pause", "kanban_resume", "kanban_finish"):
            self.assertIn(
                control,
                tools,
                f"Existing manual control {control!r} missing from plugin.yaml provides_tools",
            )
        self.assertNotIn(
            "kanban_heartbeat",
            tools,
            "plugin.yaml must never override native kanban_heartbeat",
        )

        # Then assert H1 registration in actual manifest provides_tools.
        self.assertIn(
            "kanban_handoff",
            tools,
            f"kanban_handoff missing from plugin.yaml provides_tools: {tools!r}",
        )
        self.assertIn(
            "kanban_ack",
            tools,
            f"kanban_ack missing from plugin.yaml provides_tools: {tools!r}",
        )

    def test_02_static_entrypoint_wires_h1_without_overriding_controls_or_heartbeat(self) -> None:
        """Static AST check on __init__.py (host imports not loaded offline)."""
        source = ENTRYPOINT_PATH.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(ENTRYPOINT_PATH))

        register_fn = None
        for node in tree.body:
            if isinstance(node, ast.FunctionDef) and node.name == "register":
                register_fn = node
                break
        self.assertIsNotNone(register_fn, "register(ctx) entrypoint missing from __init__.py")
        assert register_fn is not None

        # Verify existing 4 manual actions remain present in register(ctx) and no kanban_heartbeat override.
        literals = {
            node.value
            for node in ast.walk(register_fn)
            if isinstance(node, ast.Constant) and isinstance(node.value, str)
        }
        for action in ("start", "pause", "resume", "finish"):
            self.assertIn(action, literals, f"Existing manual action {action!r} missing in register(ctx)")
        self.assertNotIn(
            "kanban_heartbeat",
            literals,
            "register(ctx) must not override native kanban_heartbeat",
        )

        # Verify register(ctx) delegates to separable register_h1_tools(ctx).
        calls_h1_register = False
        for node in ast.walk(register_fn):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            if isinstance(func, ast.Name) and func.id == "register_h1_tools":
                calls_h1_register = True
            elif isinstance(func, ast.Attribute) and func.attr == "register_h1_tools":
                calls_h1_register = True
        self.assertTrue(
            calls_h1_register,
            "register(ctx) in __init__.py does not delegate to separable register_h1_tools(ctx)",
        )

    def test_03_separable_registration_schemas_and_fail_closed_without_binding(self) -> None:
        """Exercise real separable product registration without host imports."""
        import watchdog

        ctx = _SyntheticPluginContext()
        coordinator = watchdog.register_h1_tools(ctx)

        self.assertEqual(
            set(ctx.tools.keys()),
            {
                "kanban_handoff",
                "kanban_ack",
                "kanban_progress",
                "kanban_manual_heartbeat",
            },
        )
        self.assertNotIn("kanban_heartbeat", ctx.tools)

        handoff_entry = ctx.tools["kanban_handoff"]
        self.assertEqual(handoff_entry["toolset"], "kanban")
        handoff_schema = handoff_entry["schema"]
        assert isinstance(handoff_schema, dict)
        handoff_params = handoff_schema["parameters"]
        self.assertIs(handoff_params["additionalProperties"], False)
        self.assertEqual(
            set(handoff_params["properties"].keys()),
            {
                "board",
                "task_id",
                "run_id",
                "request_id",
                "recipient",
                "report",
                "summary",
                "completed",
                "remaining",
                "next_action",
                "artifacts",
            },
        )

        ack_entry = ctx.tools["kanban_ack"]
        self.assertEqual(ack_entry["toolset"], "kanban")
        ack_schema = ack_entry["schema"]
        assert isinstance(ack_schema, dict)
        ack_params = ack_schema["parameters"]
        self.assertIs(ack_params["additionalProperties"], False)
        self.assertEqual(
            set(ack_params["properties"].keys()),
            {"board", "task_id", "run_id", "handoff_id"},
        )

        # Absent qualified bindings, handlers and explicit single-scan must fail closed.
        res_handoff = ctx.call(
            "kanban_handoff",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_ACK,
                "run_id": 1,
                "request_id": "req-syn-unbound",
                "recipient": SYN_RECIPIENT,
                "report": "intermediate",
                "summary": "Summary text",
                "completed": "Done part",
                "remaining": "Open part",
                "next_action": "Review and ACK",
                "artifacts": ["docs/spec.md"],
            },
        )
        self.assertFalse(res_handoff["ok"])
        self.assertEqual(res_handoff["code"], "unqualified_binding")

        res_ack = ctx.call(
            "kanban_ack",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_ACK,
                "run_id": 1,
                "handoff_id": "h1_000000000000000000000000",
            },
        )
        self.assertFalse(res_ack["ok"])
        self.assertEqual(res_ack["code"], "unqualified_binding")

        res_scan = coordinator.scan_once()
        self.assertFalse(res_scan["ok"])
        self.assertFalse(res_scan["scanned"])
        self.assertEqual(res_scan["code"], "unqualified_binding")

    def test_04_input_validation_identity_rejection_and_scope_binding(self) -> None:
        """Verify strict explicit scope, identity/unknown rejection, and native heartbeat preservation."""
        import handoff
        import watchdog

        db_path = self._db_path("validation.sqlite3")
        store = self._open_store(db_path)
        store.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_ACK,
            current_manual_run_id=1,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="manual-claim-syn",
            eligible_recipients=(SYN_RECIPIENT,),
            personas=(SYN_PERSONA,),
        )
        clock = handoff.SyntheticClock(1_700_000_000)
        svc = handoff.OfflineHandoffService(store, clock)
        active_principal = [
            self._make_principal(
                SYN_OWNER,
                task_id=SYN_TASK_ACK,
                grants=frozenset({handoff.GRANT_HANDOFF_SEND, handoff.GRANT_REMINDER_SCAN}),
            )
        ]
        runtime = watchdog.OfflineH1Runtime(
            service=svc,
            principal_resolver=lambda: active_principal[0],
        )
        ctx = _SyntheticPluginContext()
        watchdog.register_h1_tools(ctx, offline_runtime=runtime)

        base_args = {
            "board": SYN_BOARD,
            "task_id": SYN_TASK_ACK,
            "run_id": 1,
            "request_id": "req-syn-val-1",
            "recipient": SYN_RECIPIENT,
            "report": "decision",
            "summary": "Validation test handoff",
            "completed": "Prepared state",
            "remaining": "Decision needed",
            "next_action": "Confirm decision",
            "artifacts": ["src/module.py"],
        }

        # Reject default/invalid board, invalid task_id, and non-positive/bool/string run_id.
        for bad_override in (
            {"board": "default"},
            {"board": "Bad Board!"},
            {"task_id": "not-a-task-id"},
            {"run_id": 0},
            {"run_id": -1},
            {"run_id": True},
            {"run_id": "1"},
        ):
            bad = dict(base_args, **bad_override)
            res = ctx.call("kanban_handoff", bad)
            self.assertFalse(res["ok"], f"Expected rejection for {bad_override!r}")
            self.assertEqual(res["code"], "validation_error")

        # Reject identity/authority override fields.
        for forbidden_key, forbidden_val in (
            ("actor_id", SYN_OWNER),
            ("sender_id", SYN_OWNER),
            ("principal_id", SYN_OWNER),
            ("owner_id", SYN_OWNER),
            ("grants", [handoff.GRANT_HANDOFF_SEND]),
            ("handoff_id", "h1_111111111111111111111111"),
            ("server_time", 1_700_000_000),
        ):
            bad = dict(base_args)
            bad[forbidden_key] = forbidden_val
            res = ctx.call("kanban_handoff", bad)
            self.assertFalse(res["ok"])
            self.assertEqual(res["code"], "identity_override")

        # Reject unknown fields.
        bad_unknown = dict(base_args, extra_field="unexpected")
        res_unknown = ctx.call("kanban_handoff", bad_unknown)
        self.assertFalse(res_unknown["ok"])
        self.assertEqual(res_unknown["code"], "validation_error")

        # Reject scope mismatch against trusted bound PrincipalContext.
        for mismatch in (
            {"board": "board-syn-other"},
            {"task_id": SYN_TASK_REM},
            {"run_id": 2},
        ):
            res_mm = ctx.call("kanban_handoff", dict(base_args, **mismatch))
            self.assertFalse(res_mm["ok"])
            self.assertEqual(res_mm["code"], "scope_mismatch")

        # Reject identity override on kanban_ack.
        res_ack_id = ctx.call(
            "kanban_ack",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_ACK,
                "run_id": 1,
                "handoff_id": "h1_000000000000000000000000",
                "actor_id": SYN_RECIPIENT,
            },
        )
        self.assertFalse(res_ack_id["ok"])
        self.assertEqual(res_ack_id["code"], "identity_override")

        # Native heartbeat helper remains untouched and requires no registration.
        beat_check = handoff.preserve_native_heartbeat(
            handoff.NativeHeartbeat(source="native-syn", timestamp=1_700_000_000, token="hb-1")
        )
        self.assertTrue(beat_check.preserved)
        self.assertFalse(beat_check.requires_registration)
        self.assertFalse(beat_check.implies_ack)

    def test_05_durable_handoff_wrong_actor_refused_recipient_ack_reopen_and_h1_silence(self) -> None:
        """Demonstrate durable handoff -> wrong actor refused -> recipient ACK -> reopen -> H1 silence."""
        import handoff
        import watchdog

        db_path = self._db_path("ack_silence.sqlite3")
        store1 = self._open_store(db_path)
        store1.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_ACK,
            current_manual_run_id=1,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="manual-claim-ack",
            eligible_recipients=(SYN_RECIPIENT, SYN_OTHER),
            personas=(SYN_PERSONA,),
        )
        clock = handoff.SyntheticClock(1_700_010_000)
        svc1 = handoff.OfflineHandoffService(store1, clock)

        owner_ctx = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_ACK,
            grants=frozenset({handoff.GRANT_HANDOFF_SEND, handoff.GRANT_REMINDER_SCAN}),
        )
        owner_with_ack_grant = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_ACK,
            grants=frozenset(
                {handoff.GRANT_HANDOFF_SEND, handoff.GRANT_REMINDER_SCAN, handoff.GRANT_HANDOFF_ACK}
            ),
        )
        other_ack_ctx = self._make_principal(
            SYN_OTHER,
            task_id=SYN_TASK_ACK,
            grants=frozenset({handoff.GRANT_HANDOFF_ACK}),
        )
        recipient_ungranted_ctx = self._make_principal(
            SYN_RECIPIENT,
            task_id=SYN_TASK_ACK,
            grants=frozenset(),
        )
        recipient_ack_ctx = self._make_principal(
            SYN_RECIPIENT,
            task_id=SYN_TASK_ACK,
            grants=frozenset({handoff.GRANT_HANDOFF_ACK}),
        )

        active_principal = [owner_ctx]
        runtime1 = watchdog.OfflineH1Runtime(
            service=svc1,
            principal_resolver=lambda: active_principal[0],
        )
        ctx1 = _SyntheticPluginContext()
        watchdog.register_h1_tools(ctx1, offline_runtime=runtime1)

        handoff_args = {
            "board": SYN_BOARD,
            "task_id": SYN_TASK_ACK,
            "run_id": 1,
            "request_id": "req-syn-ack-001",
            "recipient": SYN_RECIPIENT,
            "report": "completed",
            "summary": "Handoff slice ready for verification",
            "completed": "Persisted canonical comment and event",
            "remaining": "Await recipient ACK",
            "next_action": "Inspect and ACK handoff",
            "artifacts": ["docs/handoff.md", "src/slice.py"],
        }

        # 1. Durable handoff persisted; persistence, ACK, and notification reported separately.
        created = ctx1.call("kanban_handoff", handoff_args)
        self.assertTrue(created["ok"], created)
        persistence = created["persistence"]
        ack_section = created["ack"]
        notif = created["notification"]

        self.assertTrue(persistence["persisted"])
        self.assertFalse(persistence["replayed"])
        hid = persistence["handoff_id"]
        origin_cid = persistence["comment_id"]
        self.assertTrue(hid.startswith("h1_"))
        self.assertIs(type(origin_cid), int)
        self.assertGreater(origin_cid, 0)

        # Even report="completed" never auto-ACKs or mutates task lifecycle.
        self.assertFalse(ack_section["acked"])

        # Unavailable route stays unavailable (never fabricated delivery, never transient).
        self.assertTrue(notif["eligible"])
        self.assertTrue(notif["admitted"])
        self.assertEqual(notif["attempt_number"], 1)
        self.assertEqual(notif["attempt_kind"], "immediate")
        self.assertEqual(notif["route_status"], "unavailable")
        self.assertEqual(notif["delivery_status"], "unavailable")
        self.assertFalse(notif["delivered"])
        self.assertFalse(notif["transient"])
        self.assertEqual(notif["attempt_outcome"], "failed")
        self.assertEqual(notif["attempt_detail"], "route_unavailable")

        # Idempotent replay returns stable receipt without new attempt; conflict rejected.
        replayed = ctx1.call("kanban_handoff", handoff_args)
        self.assertTrue(replayed["ok"])
        self.assertTrue(replayed["persistence"]["replayed"])
        self.assertEqual(replayed["persistence"]["handoff_id"], hid)
        self.assertEqual(replayed["persistence"]["comment_id"], origin_cid)
        self.assertFalse(replayed["notification"]["admitted"])
        self.assertEqual(replayed["notification"]["reason"], "idempotent_replay")
        self.assertEqual(len(store1.list_attempts(hid)), 1)

        conflict = ctx1.call(
            "kanban_handoff",
            dict(handoff_args, summary="Conflicting summary on same request id"),
        )
        self.assertFalse(conflict["ok"])
        self.assertEqual(conflict["code"], "idempotency_conflict")

        # Revoked grant fails closed before replay.
        active_principal[0] = self._make_principal(
            SYN_OWNER, task_id=SYN_TASK_ACK, grants=frozenset()
        )
        revoked_replay = ctx1.call("kanban_handoff", handoff_args)
        self.assertFalse(revoked_replay["ok"])
        self.assertEqual(revoked_replay["code"], "unauthorized")

        # 2. Wrong actors refused for kanban_ack.
        ack_args = {
            "board": SYN_BOARD,
            "task_id": SYN_TASK_ACK,
            "run_id": 1,
            "handoff_id": hid,
        }
        active_principal[0] = other_ack_ctx
        refused_other = ctx1.call("kanban_ack", ack_args)
        self.assertFalse(refused_other["ok"])
        self.assertEqual(refused_other["code"], "unauthorized")

        active_principal[0] = owner_with_ack_grant
        refused_owner = ctx1.call("kanban_ack", ack_args)
        self.assertFalse(refused_owner["ok"])
        self.assertEqual(refused_owner["code"], "recipient_mismatch")

        active_principal[0] = recipient_ungranted_ctx
        refused_ungranted = ctx1.call("kanban_ack", ack_args)
        self.assertFalse(refused_ungranted["ok"])
        self.assertEqual(refused_ungranted["code"], "unauthorized")

        self.assertFalse(svc1.get_handoff(owner_ctx, hid).acked)

        # 3. Designated recipient ACKs; verify stored receipt immediately before duplicate ACK.
        def assert_exact_int(value: object, expected: int) -> None:
            self.assertIs(type(value), int)
            self.assertEqual(value, expected)

        clock.advance(120)
        active_principal[0] = recipient_ack_ctx
        acked1 = ctx1.call("kanban_ack", ack_args)
        self.assertIs(acked1["ok"], True, acked1)
        self.assertIsInstance(acked1["ack"], dict)
        ack1 = acked1["ack"]
        ack_comment_id = ack1["ack_comment_id"]
        ack_event_id = ack1["ack_event_id"]
        self.assertIs(ack1["acked"], True)
        self.assertEqual(ack1["handoff_id"], hid)
        assert_exact_int(ack1["origin_comment_id"], origin_cid)
        self.assertIs(type(ack_comment_id), int)
        self.assertGreater(ack_comment_id, origin_cid)
        self.assertIs(type(ack_event_id), int)
        self.assertGreater(ack_event_id, 0)
        self.assertEqual(ack1["acked_by"], SYN_RECIPIENT)
        assert_exact_int(ack1["acked_at"], 1_700_010_120)
        assert_exact_int(ack1["manual_run_id"], 1)
        acked1_ack_snapshot = {
            key: (type(value), value) for key, value in ack1.items()
        }

        def assert_committed_receipt(stored):
            self.assertIs(stored.acked, True)
            self.assertEqual(stored.handoff_id, hid)
            assert_exact_int(stored.comment_id, origin_cid)
            self.assertEqual(stored.recipient_id, SYN_RECIPIENT)
            self.assertIsNotNone(stored.ack_receipt)
            receipt = stored.ack_receipt
            assert receipt is not None
            self.assertIsInstance(receipt, handoff.AckReceipt)
            self.assertIs(receipt.acked, True)
            self.assertEqual(receipt.handoff_id, hid)
            assert_exact_int(receipt.origin_comment_id, origin_cid)
            assert_exact_int(receipt.ack_comment_id, ack_comment_id)
            assert_exact_int(receipt.ack_event_id, ack_event_id)
            self.assertEqual(receipt.acked_by, SYN_RECIPIENT)
            self.assertEqual(receipt.acked_by, stored.recipient_id)
            assert_exact_int(receipt.acked_at, 1_700_010_120)
            assert_exact_int(receipt.manual_run_id, 1)
            return receipt

        # Authorized stored receipt reread immediately after first ACK before duplicate.
        stored_after_ack1 = svc1.get_handoff(recipient_ack_ctx, hid)
        receipt1 = assert_committed_receipt(stored_after_ack1)
        owner_after_ack1 = svc1.get_handoff(owner_ctx, hid)
        owner_receipt1 = assert_committed_receipt(owner_after_ack1)
        self.assertEqual(owner_receipt1, receipt1)

        with contextlib.closing(sqlite3.connect(db_path)) as conn:
            conn.row_factory = sqlite3.Row
            stored_ack_row = conn.execute(
                """
                SELECT e.event_id, e.comment_id, e.handoff_id, e.event_type,
                       e.actor_id, e.origin_comment_id, e.manual_run_id, e.created_at,
                       c.author_id, c.body
                FROM handoff_events AS e
                JOIN comments AS c ON c.comment_id = e.comment_id
                WHERE e.event_id = ?
                """,
                (receipt1.ack_event_id,),
            ).fetchone()
        self.assertIsNotNone(stored_ack_row)
        assert stored_ack_row is not None
        assert_exact_int(stored_ack_row["event_id"], receipt1.ack_event_id)
        self.assertEqual(stored_ack_row["event_type"], "handoff.acked")
        self.assertEqual(stored_ack_row["handoff_id"], hid)
        assert_exact_int(stored_ack_row["origin_comment_id"], origin_cid)
        assert_exact_int(stored_ack_row["comment_id"], receipt1.ack_comment_id)
        self.assertEqual(stored_ack_row["actor_id"], SYN_RECIPIENT)
        self.assertEqual(stored_ack_row["author_id"], SYN_RECIPIENT)
        assert_exact_int(stored_ack_row["manual_run_id"], 1)
        assert_exact_int(stored_ack_row["created_at"], 1_700_010_120)
        ack_body = stored_ack_row["body"]
        self.assertTrue(ack_body.startswith(handoff.COMMENT_PREFIX))
        ack_payload = json.loads(ack_body[len(handoff.COMMENT_PREFIX) :])
        self.assertEqual(ack_payload["type"], "handoff.acked")
        self.assertEqual(ack_payload["handoff_id"], hid)
        assert_exact_int(ack_payload["origin_comment_id"], origin_cid)
        self.assertEqual(ack_payload["actor_id"], SYN_RECIPIENT)
        assert_exact_int(ack_payload["manual_run_id"], 1)
        assert_exact_int(ack_payload["server_time"], 1_700_010_120)

        clock.advance(30)
        acked2 = ctx1.call("kanban_ack", ack_args)
        self.assertIs(acked2["ok"], True)
        self.assertIsInstance(acked2["ack"], dict)
        self.assertIs(acked2["ack"]["acked"], True)
        self.assertEqual(
            {key: (type(value), value) for key, value in acked2["ack"].items()},
            acked1_ack_snapshot,
        )

        # Task ownership, status, and claim remain untouched.
        snap = store1.get_task_snapshot(
            board_id=SYN_BOARD, tenant_id=SYN_TENANT, task_id=SYN_TASK_ACK
        )
        self.assertEqual(snap.owner_id, SYN_OWNER)
        self.assertEqual(snap.status, "running")
        self.assertEqual(snap.claim_token, "manual-claim-ack")

        # 4. Real close and reopen on same SQLite file.
        store1.close()
        store2 = self._open_store(db_path)
        svc2 = handoff.OfflineHandoffService(store2, clock)
        reopened = svc2.get_handoff(recipient_ack_ctx, hid)
        self.assertTrue(reopened.acked)
        self.assertIsNotNone(reopened.ack_receipt)
        assert reopened.ack_receipt is not None
        self.assertEqual(reopened.ack_receipt.ack_comment_id, acked1["ack"]["ack_comment_id"])

        # 5. Advance past 900s and run explicit single-scan -> H1 silence.
        clock.advance(1200)
        active_principal[0] = owner_ctx
        runtime2 = watchdog.OfflineH1Runtime(
            service=svc2,
            principal_resolver=lambda: active_principal[0],
        )
        ctx2 = _SyntheticPluginContext()
        coordinator2 = watchdog.register_h1_tools(ctx2, offline_runtime=runtime2)

        scan = coordinator2.scan_once()
        self.assertTrue(scan["ok"], scan)
        self.assertTrue(scan["scanned"])
        self.assertEqual(scan["admitted"], [])
        self.assertFalse(scan["decisions"][hid]["admitted"])
        self.assertEqual(scan["decisions"][hid]["reason"], "acked")
        self.assertEqual(len(store2.list_attempts(hid)), 1)

        with contextlib.closing(sqlite3.connect(db_path)) as conn:
            ack_count = conn.execute(
                "SELECT COUNT(*) FROM handoff_events WHERE handoff_id = ? AND event_type = 'handoff.acked'",
                (hid,),
            ).fetchone()[0]
        self.assertEqual(ack_count, 1)

    def test_06_unacknowledged_due_and_duplicate_suppression_including_restart(self) -> None:
        """Demonstrate unacknowledged reminder due, unavailable route, and duplicate suppression across restart."""
        import handoff
        import watchdog

        db_path = self._db_path("reminder_scan.sqlite3")
        store1 = self._open_store(db_path)
        store1.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_REM,
            current_manual_run_id=1,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="manual-claim-rem",
            eligible_recipients=(SYN_RECIPIENT,),
            personas=(SYN_PERSONA,),
        )
        clock = handoff.SyntheticClock(1_700_020_000)
        svc1 = handoff.OfflineHandoffService(store1, clock)
        owner_ctx = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_REM,
            grants=frozenset({handoff.GRANT_HANDOFF_SEND, handoff.GRANT_REMINDER_SCAN}),
        )
        runtime1 = watchdog.OfflineH1Runtime(
            service=svc1,
            principal_resolver=lambda: owner_ctx,
        )
        ctx1 = _SyntheticPluginContext()
        coordinator1 = watchdog.register_h1_tools(ctx1, offline_runtime=runtime1)

        # Create unacknowledged handoff at T0.
        created = ctx1.call(
            "kanban_handoff",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_REM,
                "run_id": 1,
                "request_id": "req-syn-rem-001",
                "recipient": SYN_RECIPIENT,
                "report": "problem",
                "summary": "Blocked awaiting review input",
                "completed": "Isolated issue",
                "remaining": "Recipient review",
                "next_action": "Review and ACK",
                "artifacts": ["reports/trace.txt"],
            },
        )
        self.assertTrue(created["ok"], created)
        hid = created["persistence"]["handoff_id"]
        self.assertFalse(created["ack"]["acked"])
        self.assertEqual(created["notification"]["attempt_number"], 1)
        self.assertEqual(created["notification"]["route_status"], "unavailable")
        self.assertEqual(created["notification"]["delivery_status"], "unavailable")
        self.assertFalse(created["notification"]["delivered"])
        self.assertFalse(created["notification"]["transient"])

        # T0 + 600s: scan runs, cooldown suppresses early reminder (<900s).
        clock.advance(600)
        scan_600 = coordinator1.scan_once()
        self.assertTrue(scan_600["ok"])
        self.assertTrue(scan_600["scanned"])
        self.assertEqual(scan_600["admitted"], [])
        self.assertEqual(scan_600["decisions"][hid]["reason"], "cooldown")

        # T0 + 900s (+300s since last scan): duplicate/early scan suppressed by 600s scan interval.
        clock.advance(300)
        scan_early = coordinator1.scan_once()
        self.assertTrue(scan_early["ok"])
        self.assertFalse(scan_early["scanned"])
        self.assertEqual(scan_early["skipped_reason"], "scan_interval")
        self.assertEqual(scan_early["admitted"], [])

        # T0 + 1200s (+600s since last scan, +1200s >= 900s): reminder #1 (attempt #2) due.
        clock.advance(300)
        scan_1200 = coordinator1.scan_once()
        self.assertTrue(scan_1200["ok"])
        self.assertTrue(scan_1200["scanned"])
        self.assertEqual(len(scan_1200["admitted"]), 1)
        rem1 = scan_1200["admitted"][0]
        self.assertEqual(rem1["handoff_id"], hid)
        self.assertEqual(rem1["attempt_number"], 2)
        self.assertEqual(rem1["attempt_kind"], "reminder")
        self.assertEqual(rem1["route_status"], "unavailable")
        self.assertEqual(rem1["delivery_status"], "unavailable")
        self.assertFalse(rem1["delivered"])
        self.assertFalse(rem1["transient"])
        self.assertEqual(rem1["attempt_outcome"], "failed")
        self.assertEqual(rem1["attempt_detail"], "route_unavailable")

        # Immediate duplicate scan at same timestamp is suppressed.
        dup_same_ts = coordinator1.scan_once()
        self.assertTrue(dup_same_ts["ok"])
        self.assertFalse(dup_same_ts["scanned"])
        self.assertEqual(dup_same_ts["skipped_reason"], "scan_interval")
        self.assertEqual(dup_same_ts["admitted"], [])

        # Restart (close & reopen SQLite store and build fresh service/runtime/registration).
        store1.close()
        store2 = self._open_store(db_path)
        svc2 = handoff.OfflineHandoffService(store2, clock)
        runtime2 = watchdog.OfflineH1Runtime(
            service=svc2,
            principal_resolver=lambda: owner_ctx,
        )
        ctx2 = _SyntheticPluginContext()
        coordinator2 = watchdog.register_h1_tools(ctx2, offline_runtime=runtime2)

        # T0 + 1500s (+300s since last scan): duplicate still suppressed across restart.
        clock.advance(300)
        scan_after_restart_early = coordinator2.scan_once()
        self.assertTrue(scan_after_restart_early["ok"])
        self.assertFalse(scan_after_restart_early["scanned"])
        self.assertEqual(scan_after_restart_early["skipped_reason"], "scan_interval")
        self.assertEqual(scan_after_restart_early["admitted"], [])

        # T0 + 1800s (+600s since attempt #2): cooldown still active (<900s).
        clock.advance(300)
        scan_1800 = coordinator2.scan_once()
        self.assertTrue(scan_1800["ok"])
        self.assertTrue(scan_1800["scanned"])
        self.assertEqual(scan_1800["admitted"], [])
        self.assertEqual(scan_1800["decisions"][hid]["reason"], "cooldown")

        # T0 + 2400s (+1200s since attempt #2): reminder #2 (attempt #3, final cap) admitted.
        clock.advance(600)
        scan_2400 = coordinator2.scan_once()
        self.assertTrue(scan_2400["ok"])
        self.assertTrue(scan_2400["scanned"])
        self.assertEqual(len(scan_2400["admitted"]), 1)
        rem2 = scan_2400["admitted"][0]
        self.assertEqual(rem2["attempt_number"], 3)
        self.assertEqual(rem2["attempt_kind"], "reminder")
        self.assertEqual(rem2["route_status"], "unavailable")
        self.assertEqual(rem2["delivery_status"], "unavailable")
        self.assertFalse(rem2["delivered"])
        self.assertFalse(rem2["transient"])

        # Restart again and advance +1200s: cap (1 immediate + 2 reminders = 3) suppresses further reminders.
        store2.close()
        store3 = self._open_store(db_path)
        svc3 = handoff.OfflineHandoffService(store3, clock)
        runtime3 = watchdog.OfflineH1Runtime(
            service=svc3,
            principal_resolver=lambda: owner_ctx,
        )
        ctx3 = _SyntheticPluginContext()
        coordinator3 = watchdog.register_h1_tools(ctx3, offline_runtime=runtime3)

        clock.advance(1200)
        scan_3600 = coordinator3.scan_once()
        self.assertTrue(scan_3600["ok"])
        self.assertTrue(scan_3600["scanned"])
        self.assertEqual(scan_3600["admitted"], [])
        self.assertEqual(scan_3600["decisions"][hid]["reason"], "attempt_cap")
        self.assertEqual(len(store3.list_attempts(hid)), 3)

    def test_07_hold_and_no_added_grant_in_flight_suppression(self) -> None:
        """Verify hold suppression and zero added grants when sender lacks reminder_scan grant."""
        import handoff
        import watchdog

        db_path = self._db_path("hold_and_grants.sqlite3")
        store = self._open_store(db_path)
        store.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_HOLD,
            current_manual_run_id=1,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="manual-claim-hold",
            hold_reason="awaiting_operator",
            eligible_recipients=(SYN_RECIPIENT,),
        )
        store.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=SYN_TASK_NO_SCAN_GRANT,
            current_manual_run_id=1,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="manual-claim-noscan",
            eligible_recipients=(SYN_RECIPIENT,),
        )
        clock = handoff.SyntheticClock(1_700_030_000)
        svc = handoff.OfflineHandoffService(store, clock)

        # Case A: Held task persists handoff but suppresses notification & reminder scan.
        hold_ctx = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_HOLD,
            grants=frozenset({handoff.GRANT_HANDOFF_SEND, handoff.GRANT_REMINDER_SCAN}),
        )
        active = [hold_ctx]
        runtime = watchdog.OfflineH1Runtime(
            service=svc,
            principal_resolver=lambda: active[0],
        )
        ctx = _SyntheticPluginContext()
        coordinator = watchdog.register_h1_tools(ctx, offline_runtime=runtime)

        res_hold = ctx.call(
            "kanban_handoff",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_HOLD,
                "run_id": 1,
                "request_id": "req-syn-hold-001",
                "recipient": SYN_RECIPIENT,
                "report": "intermediate",
                "summary": "Handoff while on hold",
                "completed": "Drafted notes",
                "remaining": "Wait for hold release",
                "next_action": "Review after hold",
            },
        )
        self.assertTrue(res_hold["ok"], res_hold)
        self.assertTrue(res_hold["persistence"]["persisted"])
        self.assertFalse(res_hold["notification"]["admitted"])
        self.assertEqual(res_hold["notification"]["reason"], "hold")

        clock.advance(1200)
        scan_hold = coordinator.scan_once()
        self.assertTrue(scan_hold["ok"])
        self.assertEqual(scan_hold["admitted"], [])
        self.assertEqual(
            scan_hold["decisions"][res_hold["persistence"]["handoff_id"]]["reason"],
            "hold",
        )

        # Case B: Sender with GRANT_HANDOFF_SEND only (no GRANT_REMINDER_SCAN) gets no added grant.
        send_only_ctx = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_NO_SCAN_GRANT,
            grants=frozenset({handoff.GRANT_HANDOFF_SEND}),
        )
        active[0] = send_only_ctx
        res_send_only = ctx.call(
            "kanban_handoff",
            {
                "board": SYN_BOARD,
                "task_id": SYN_TASK_NO_SCAN_GRANT,
                "run_id": 1,
                "request_id": "req-syn-noscan-001",
                "recipient": SYN_RECIPIENT,
                "report": "intermediate",
                "summary": "Handoff without reminder scan grant",
                "completed": "Prepared payload",
                "remaining": "Await ack",
                "next_action": "Inspect handoff",
            },
        )
        self.assertTrue(res_send_only["ok"], res_send_only)
        notif_so = res_send_only["notification"]
        self.assertTrue(notif_so["admitted"])
        self.assertEqual(notif_so["route_status"], "unavailable")
        self.assertEqual(notif_so["delivery_status"], "unavailable")
        self.assertFalse(notif_so["delivered"])
        self.assertFalse(notif_so["transient"])
        # Because GRANT_REMINDER_SCAN was not held, handler did not elevate grants to record outcome.
        self.assertEqual(notif_so["attempt_outcome"], "in_flight")
        self.assertFalse(notif_so["attempt_recorded"])

        # Subsequent reminder scan as authorized scanner respects in_flight overlap prevention.
        clock.advance(1200)
        active[0] = self._make_principal(
            SYN_OWNER,
            task_id=SYN_TASK_NO_SCAN_GRANT,
            grants=frozenset({handoff.GRANT_REMINDER_SCAN}),
        )
        scan_inflight = coordinator.scan_once()
        self.assertTrue(scan_inflight["ok"])
        self.assertEqual(scan_inflight["admitted"], [])
        self.assertEqual(
            scan_inflight["decisions"][res_send_only["persistence"]["handoff_id"]]["reason"],
            "in_flight",
        )

    def _make_recording_fault_service(self, store, clock):
        import handoff

        class _RecordingBoundaryFaultService(handoff.OfflineHandoffService):
            def __init__(self, store_arg, clock_arg) -> None:
                super().__init__(store_arg, clock_arg)
                self.record_calls: list[tuple[str, int, str, str]] = []
                self.next_fault: object = None
                self.faults_by_handoff: dict[str, object] = {}

            def record_attempt_result(
                self,
                ctx,
                *,
                handoff_id: str,
                attempt_id: int,
                outcome: str,
                detail: str = "",
            ):
                self.record_calls.append((handoff_id, attempt_id, outcome, detail))
                fault = self.faults_by_handoff.pop(handoff_id, None)
                if fault is None and self.next_fault is not None:
                    fault = self.next_fault
                    self.next_fault = None
                if isinstance(fault, Exception):
                    raise fault
                if isinstance(fault, tuple) and fault[0] == "already_resolved":
                    _, prior_outcome, prior_detail = fault
                    prior = super().record_attempt_result(
                        ctx,
                        handoff_id=handoff_id,
                        attempt_id=attempt_id,
                        outcome=prior_outcome,
                        detail=prior_detail,
                    )
                    assert prior.applied is True
                    return super().record_attempt_result(
                        ctx,
                        handoff_id=handoff_id,
                        attempt_id=attempt_id,
                        outcome=outcome,
                        detail=detail,
                    )
                return super().record_attempt_result(
                    ctx,
                    handoff_id=handoff_id,
                    attempt_id=attempt_id,
                    outcome=outcome,
                    detail=detail,
                )

        return _RecordingBoundaryFaultService(store, clock)

    def test_08_creation_post_commit_recording_errors_already_resolved_and_no_authority(
        self,
    ) -> None:
        """Fault-inject recording boundary after real creation commits; verify states, reopen, and dedup."""
        import handoff
        import watchdog

        task_id = "t_aa000011"
        db_path = self._db_path("create_recording_faults.sqlite3")
        store1 = self._open_store(db_path)
        store1.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=task_id,
            current_manual_run_id=1,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="manual-claim-create-fault",
            eligible_recipients=(SYN_RECIPIENT,),
            personas=(SYN_PERSONA,),
        )
        clock = handoff.SyntheticClock(1_700_040_000)
        svc1 = self._make_recording_fault_service(store1, clock)
        owner_full_ctx = self._make_principal(
            SYN_OWNER,
            task_id=task_id,
            grants=frozenset({handoff.GRANT_HANDOFF_SEND, handoff.GRANT_REMINDER_SCAN}),
        )
        owner_send_only_ctx = self._make_principal(
            SYN_OWNER,
            task_id=task_id,
            grants=frozenset({handoff.GRANT_HANDOFF_SEND}),
        )
        active = [owner_full_ctx]
        runtime1 = watchdog.OfflineH1Runtime(
            service=svc1,
            principal_resolver=lambda: active[0],
        )
        ctx1 = _SyntheticPluginContext()
        watchdog.register_h1_tools(ctx1, offline_runtime=runtime1)

        def make_args(req_id: str) -> dict[str, object]:
            return {
                "board": SYN_BOARD,
                "task_id": task_id,
                "run_id": 1,
                "request_id": req_id,
                "recipient": SYN_RECIPIENT,
                "report": "intermediate",
                "summary": f"Summary for {req_id}",
                "completed": "Persisted canonical handoff",
                "remaining": "Await ACK",
                "next_action": "Review and ACK",
                "artifacts": ["docs/create.md"],
            }

        # 1. Recording failure (unexpected Exception) after real commit preserves persistence/IDs/ACK.
        svc1.next_fault = RuntimeError("secret_create_exc_9f1a")
        args_fail = make_args("req-create-fail")
        res_fail = ctx1.call("kanban_handoff", args_fail)
        self.assertTrue(res_fail["ok"], res_fail)
        self.assertNotIn("secret_create_exc_9f1a", json.dumps(res_fail))
        self.assertNotIn("RuntimeError", json.dumps(res_fail))
        self.assertTrue(res_fail["persistence"]["persisted"])
        self.assertFalse(res_fail["persistence"]["replayed"])
        hid_fail = res_fail["persistence"]["handoff_id"]
        cid_fail = res_fail["persistence"]["comment_id"]
        self.assertTrue(hid_fail.startswith("h1_"))
        self.assertGreater(cid_fail, 0)
        self.assertFalse(res_fail["ack"]["acked"])
        notif_fail = res_fail["notification"]
        self.assertTrue(notif_fail["eligible"])
        self.assertTrue(notif_fail["admitted"])
        self.assertEqual(notif_fail["attempt_number"], 1)
        self.assertEqual(notif_fail["attempt_kind"], "immediate")
        self.assertEqual(notif_fail["admitted_at"], 1_700_040_000)
        self.assertEqual(notif_fail["reason"], "immediate_admitted")
        self.assertEqual(notif_fail["route_status"], "unavailable")
        self.assertEqual(notif_fail["delivery_status"], "unavailable")
        self.assertFalse(notif_fail["delivered"])
        self.assertFalse(notif_fail["transient"])
        self.assertEqual(notif_fail.get("attempt_recording_status"), "recording_failed")
        self.assertEqual(notif_fail.get("attempt_recording_reason"), "recording_failed")
        self.assertFalse(notif_fail.get("attempt_recorded"))
        self.assertIs(notif_fail.get("attempt_applied"), False)
        self.assertEqual(notif_fail.get("attempt_outcome"), "unknown")
        self.assertIsNone(notif_fail.get("attempt_detail"))
        self.assertEqual(
            len([c for c in svc1.record_calls if c[0] == hid_fail]),
            1,
            "Recording error must not trigger retry",
        )

        # Idempotent replay after recording failure preserves stable IDs and dedup (no new attempt).
        replay_fail = ctx1.call("kanban_handoff", args_fail)
        self.assertTrue(replay_fail["ok"], replay_fail)
        self.assertTrue(replay_fail["persistence"]["replayed"])
        self.assertEqual(replay_fail["persistence"]["handoff_id"], hid_fail)
        self.assertEqual(replay_fail["persistence"]["comment_id"], cid_fail)
        self.assertFalse(replay_fail["notification"]["admitted"])
        self.assertEqual(replay_fail["notification"]["reason"], "idempotent_replay")
        self.assertEqual(
            replay_fail["notification"].get("attempt_recording_status"),
            "not_attempted",
        )
        self.assertIsNone(replay_fail["notification"].get("attempt_detail"))
        self.assertEqual(len(store1.list_attempts(hid_fail)), 1)

        # 2. Recording failure (HandoffError) after real commit: no leakage, no retry.
        svc1.next_fault = handoff.ConsistencyError("secret_handoff_err_7c2b")
        res_herr = ctx1.call("kanban_handoff", make_args("req-create-herr"))
        self.assertTrue(res_herr["ok"], res_herr)
        self.assertNotIn("secret_handoff_err_7c2b", json.dumps(res_herr))
        self.assertNotIn("ConsistencyError", json.dumps(res_herr))
        hid_herr = res_herr["persistence"]["handoff_id"]
        cid_herr = res_herr["persistence"]["comment_id"]
        self.assertTrue(res_herr["persistence"]["persisted"])
        self.assertFalse(res_herr["ack"]["acked"])
        notif_herr = res_herr["notification"]
        self.assertTrue(notif_herr["admitted"])
        self.assertEqual(notif_herr["route_status"], "unavailable")
        self.assertEqual(notif_herr["delivery_status"], "unavailable")
        self.assertFalse(notif_herr["delivered"])
        self.assertFalse(notif_herr["transient"])
        self.assertEqual(notif_herr.get("attempt_recording_status"), "recording_failed")
        self.assertFalse(notif_herr.get("attempt_recorded"))
        self.assertIs(notif_herr.get("attempt_applied"), False)
        self.assertEqual(notif_herr.get("attempt_outcome"), "unknown")
        self.assertIsNone(notif_herr.get("attempt_detail"))
        self.assertEqual(len([c for c in svc1.record_calls if c[0] == hid_herr]), 1)

        # 3. Applied success (control).
        res_ok = ctx1.call("kanban_handoff", make_args("req-create-ok"))
        self.assertTrue(res_ok["ok"], res_ok)
        hid_ok = res_ok["persistence"]["handoff_id"]
        cid_ok = res_ok["persistence"]["comment_id"]
        notif_ok = res_ok["notification"]
        self.assertEqual(notif_ok.get("attempt_recording_status"), "recorded")
        self.assertEqual(notif_ok.get("attempt_recording_reason"), "recorded")
        self.assertIs(notif_ok.get("attempt_recorded"), True)
        self.assertIs(notif_ok.get("attempt_applied"), True)
        self.assertEqual(notif_ok.get("attempt_outcome"), "failed")
        self.assertEqual(notif_ok.get("attempt_detail"), "route_unavailable")
        self.assertEqual(notif_ok["route_status"], "unavailable")
        self.assertEqual(notif_ok["delivery_status"], "unavailable")
        self.assertFalse(notif_ok["delivered"])
        self.assertFalse(notif_ok["transient"])

        # 4. Non-applied prior resolution (applied=False, already_resolved) -> no invented detail.
        svc1.next_fault = ("already_resolved", "failed", "prior_external_marker")
        res_already = ctx1.call("kanban_handoff", make_args("req-create-already"))
        self.assertTrue(res_already["ok"], res_already)
        hid_already = res_already["persistence"]["handoff_id"]
        cid_already = res_already["persistence"]["comment_id"]
        notif_already = res_already["notification"]
        self.assertTrue(notif_already["admitted"])
        self.assertEqual(notif_already["route_status"], "unavailable")
        self.assertEqual(notif_already["delivery_status"], "unavailable")
        self.assertFalse(notif_already["delivered"])
        self.assertFalse(notif_already["transient"])
        self.assertEqual(notif_already.get("attempt_recording_status"), "already_resolved")
        self.assertEqual(notif_already.get("attempt_recording_reason"), "already_resolved")
        self.assertIs(notif_already.get("attempt_recorded"), False)
        self.assertIs(notif_already.get("attempt_applied"), False)
        self.assertEqual(notif_already.get("attempt_outcome"), "failed")
        self.assertIsNone(notif_already.get("attempt_detail"))
        self.assertEqual(len([c for c in svc1.record_calls if c[0] == hid_already]), 1)

        # 5. No authority (GRANT_HANDOFF_SEND only) -> distinct from failure and already_resolved.
        active[0] = owner_send_only_ctx
        res_noauth = ctx1.call("kanban_handoff", make_args("req-create-noauth"))
        self.assertTrue(res_noauth["ok"], res_noauth)
        hid_noauth = res_noauth["persistence"]["handoff_id"]
        cid_noauth = res_noauth["persistence"]["comment_id"]
        notif_noauth = res_noauth["notification"]
        self.assertTrue(notif_noauth["admitted"])
        self.assertEqual(notif_noauth["route_status"], "unavailable")
        self.assertEqual(notif_noauth["delivery_status"], "unavailable")
        self.assertFalse(notif_noauth["delivered"])
        self.assertFalse(notif_noauth["transient"])
        self.assertEqual(notif_noauth.get("attempt_recording_status"), "no_authority")
        self.assertEqual(
            notif_noauth.get("attempt_recording_reason"),
            "missing_reminder_scan_grant",
        )
        self.assertIs(notif_noauth.get("attempt_recorded"), False)
        self.assertIs(notif_noauth.get("attempt_applied"), False)
        self.assertEqual(notif_noauth.get("attempt_outcome"), "in_flight")
        self.assertIsNone(notif_noauth.get("attempt_detail"))
        self.assertEqual(len([c for c in svc1.record_calls if c[0] == hid_noauth]), 0)

        # Verify all 4 admitted states are mutually distinct.
        distinct_statuses = {
            notif_ok["attempt_recording_status"],
            notif_fail["attempt_recording_status"],
            notif_already["attempt_recording_status"],
            notif_noauth["attempt_recording_status"],
        }
        self.assertEqual(
            distinct_statuses,
            {"recorded", "recording_failed", "already_resolved", "no_authority"},
        )

        # 6. Real close and reopen: verify durable handoffs, attempt rows, and dedup on scan.
        store1.close()
        store2 = self._open_store(db_path)
        svc2 = handoff.OfflineHandoffService(store2, clock)
        for hid, expected_cid in (
            (hid_fail, cid_fail),
            (hid_herr, cid_herr),
            (hid_ok, cid_ok),
            (hid_already, cid_already),
            (hid_noauth, cid_noauth),
        ):
            replayed = svc2.get_handoff(owner_full_ctx, hid)
            self.assertEqual(replayed.comment_id, expected_cid)
            self.assertFalse(replayed.acked)

        att_fail = store2.list_attempts(hid_fail)
        self.assertEqual(len(att_fail), 1)
        self.assertEqual(att_fail[0].status, "in_flight")
        self.assertIsNone(att_fail[0].outcome_detail)

        att_herr = store2.list_attempts(hid_herr)
        self.assertEqual(len(att_herr), 1)
        self.assertEqual(att_herr[0].status, "in_flight")
        self.assertIsNone(att_herr[0].outcome_detail)

        att_ok = store2.list_attempts(hid_ok)
        self.assertEqual(len(att_ok), 1)
        self.assertEqual(att_ok[0].status, "failed")
        self.assertEqual(att_ok[0].outcome_detail, "route_unavailable")

        att_already = store2.list_attempts(hid_already)
        self.assertEqual(len(att_already), 1)
        self.assertEqual(att_already[0].status, "failed")
        self.assertEqual(att_already[0].outcome_detail, "prior_external_marker")

        att_noauth = store2.list_attempts(hid_noauth)
        self.assertEqual(len(att_noauth), 1)
        self.assertEqual(att_noauth[0].status, "in_flight")
        self.assertIsNone(att_noauth[0].outcome_detail)

        clock.advance(1200)
        runtime2 = watchdog.OfflineH1Runtime(
            service=svc2,
            principal_resolver=lambda: owner_full_ctx,
        )
        ctx2 = _SyntheticPluginContext()
        coordinator2 = watchdog.register_h1_tools(ctx2, offline_runtime=runtime2)
        scan_after_reopen = coordinator2.scan_once()
        self.assertTrue(scan_after_reopen["ok"], scan_after_reopen)
        self.assertTrue(scan_after_reopen["scanned"])
        for in_flight_hid in (hid_fail, hid_herr, hid_noauth):
            self.assertFalse(scan_after_reopen["decisions"][in_flight_hid]["admitted"])
            self.assertEqual(
                scan_after_reopen["decisions"][in_flight_hid]["reason"],
                "in_flight",
            )
            self.assertEqual(len(store2.list_attempts(in_flight_hid)), 1)
        for resolved_hid in (hid_ok, hid_already):
            self.assertTrue(scan_after_reopen["decisions"][resolved_hid]["admitted"])
            self.assertEqual(len(store2.list_attempts(resolved_hid)), 2)

    def test_09_mixed_scan_post_commit_recording_errors_independent_processing_reopen_and_dedup(
        self,
    ) -> None:
        """Fault-inject mixed scan recording boundary after commit; verify independent processing, reopen, and dedup."""
        import handoff
        import watchdog

        task_id = "t_bb000012"
        db_path = self._db_path("mixed_scan_recording_faults.sqlite3")
        store1 = self._open_store(db_path)
        store1.seed_task(
            board_id=SYN_BOARD,
            tenant_id=SYN_TENANT,
            task_id=task_id,
            current_manual_run_id=1,
            owner_id=SYN_OWNER,
            status="running",
            claim_token="manual-claim-mixed-scan",
            eligible_recipients=(SYN_RECIPIENT,),
            personas=(SYN_PERSONA,),
        )
        clock = handoff.SyntheticClock(1_700_050_000)
        svc1 = self._make_recording_fault_service(store1, clock)
        owner_ctx = self._make_principal(
            SYN_OWNER,
            task_id=task_id,
            grants=frozenset({handoff.GRANT_HANDOFF_SEND, handoff.GRANT_REMINDER_SCAN}),
        )
        recipient_ctx = self._make_principal(
            SYN_RECIPIENT,
            task_id=task_id,
            grants=frozenset({handoff.GRANT_HANDOFF_ACK}),
        )
        active = [owner_ctx]
        runtime1 = watchdog.OfflineH1Runtime(
            service=svc1,
            principal_resolver=lambda: active[0],
        )
        ctx1 = _SyntheticPluginContext()
        coordinator1 = watchdog.register_h1_tools(ctx1, offline_runtime=runtime1)

        def create_one(req_id: str) -> str:
            res = ctx1.call(
                "kanban_handoff",
                {
                    "board": SYN_BOARD,
                    "task_id": task_id,
                    "run_id": 1,
                    "request_id": req_id,
                    "recipient": SYN_RECIPIENT,
                    "report": "problem",
                    "summary": f"Mixed scan item {req_id}",
                    "completed": "Step done",
                    "remaining": "Await ack",
                    "next_action": "Acknowledge",
                    "artifacts": ["reports/item.txt"],
                },
            )
            self.assertTrue(res["ok"], res)
            return str(res["persistence"]["handoff_id"])

        # Order guarantees hid_fail is processed before hid_already and hid_ok.
        hid_fail = create_one("req-mix-1-fail")
        hid_already = create_one("req-mix-2-already")
        hid_ok = create_one("req-mix-3-ok")
        hid_acked = create_one("req-mix-4-acked")

        active[0] = recipient_ctx
        ack_res = ctx1.call(
            "kanban_ack",
            {
                "board": SYN_BOARD,
                "task_id": task_id,
                "run_id": 1,
                "handoff_id": hid_acked,
            },
        )
        self.assertTrue(ack_res["ok"], ack_res)
        active[0] = owner_ctx

        svc1.record_calls.clear()
        svc1.faults_by_handoff[hid_fail] = RuntimeError("secret_scan_exc_4d8e")
        svc1.faults_by_handoff[hid_already] = (
            "already_resolved",
            "unknown",
            "prior_scan_resolution",
        )

        clock.advance(1200)
        scan_ts = clock.now()
        scan = coordinator1.scan_once()
        self.assertTrue(scan["ok"], scan)
        self.assertNotIn("secret_scan_exc_4d8e", json.dumps(scan))
        self.assertNotIn("RuntimeError", json.dumps(scan))
        self.assertTrue(scan["scanned"])
        self.assertEqual(scan["scanned_at"], scan_ts)
        self.assertIsNone(scan["skipped_reason"])
        self.assertEqual(scan["next_scan_at"], scan_ts + handoff.SCAN_INTERVAL_SECONDS)

        # Decisions preserve all 4 handoffs (3 admitted + 1 non-admitted acked).
        self.assertEqual(
            set(scan["decisions"].keys()),
            {hid_fail, hid_already, hid_ok, hid_acked},
        )
        self.assertFalse(scan["decisions"][hid_acked]["admitted"])
        self.assertEqual(scan["decisions"][hid_acked]["reason"], "acked")
        for admitted_hid in (hid_fail, hid_already, hid_ok):
            dec = scan["decisions"][admitted_hid]
            self.assertTrue(dec["admitted"])
            self.assertEqual(dec["attempt_number"], 2)
            self.assertEqual(dec["attempt_kind"], "reminder")
            self.assertEqual(dec["route_status"], "unavailable")
            self.assertEqual(dec["delivery_status"], "unavailable")
            self.assertFalse(dec["delivered"])
            self.assertFalse(dec["transient"])

        # Admitted reports preserve all 3 committed admissions and process each independently.
        admitted_by_hid = {item["handoff_id"]: item for item in scan["admitted"]}
        self.assertEqual(set(admitted_by_hid.keys()), {hid_fail, hid_already, hid_ok})

        rep_fail = admitted_by_hid[hid_fail]
        self.assertEqual(rep_fail["attempt_number"], 2)
        self.assertEqual(rep_fail["attempt_kind"], "reminder")
        self.assertEqual(rep_fail["route_status"], "unavailable")
        self.assertEqual(rep_fail["delivery_status"], "unavailable")
        self.assertFalse(rep_fail["delivered"])
        self.assertFalse(rep_fail["transient"])
        self.assertEqual(rep_fail.get("attempt_recording_status"), "recording_failed")
        self.assertEqual(rep_fail.get("attempt_recording_reason"), "recording_failed")
        self.assertIs(rep_fail.get("attempt_recorded"), False)
        self.assertIs(rep_fail.get("attempt_applied"), False)
        self.assertEqual(rep_fail.get("attempt_outcome"), "unknown")
        self.assertIsNone(rep_fail.get("attempt_detail"))

        rep_already = admitted_by_hid[hid_already]
        self.assertEqual(rep_already["attempt_number"], 2)
        self.assertEqual(rep_already["route_status"], "unavailable")
        self.assertEqual(rep_already["delivery_status"], "unavailable")
        self.assertFalse(rep_already["delivered"])
        self.assertFalse(rep_already["transient"])
        self.assertEqual(rep_already.get("attempt_recording_status"), "already_resolved")
        self.assertEqual(rep_already.get("attempt_recording_reason"), "already_resolved")
        self.assertIs(rep_already.get("attempt_recorded"), False)
        self.assertIs(rep_already.get("attempt_applied"), False)
        self.assertEqual(rep_already.get("attempt_outcome"), "unknown")
        self.assertIsNone(rep_already.get("attempt_detail"))

        rep_ok = admitted_by_hid[hid_ok]
        self.assertEqual(rep_ok["attempt_number"], 2)
        self.assertEqual(rep_ok["route_status"], "unavailable")
        self.assertEqual(rep_ok["delivery_status"], "unavailable")
        self.assertFalse(rep_ok["delivered"])
        self.assertFalse(rep_ok["transient"])
        self.assertEqual(rep_ok.get("attempt_recording_status"), "recorded")
        self.assertEqual(rep_ok.get("attempt_recording_reason"), "recorded")
        self.assertIs(rep_ok.get("attempt_recorded"), True)
        self.assertIs(rep_ok.get("attempt_applied"), True)
        self.assertEqual(rep_ok.get("attempt_outcome"), "failed")
        self.assertEqual(rep_ok.get("attempt_detail"), "route_unavailable")

        # Exactly one recording call per admitted attempt (no retry, no call for acked).
        self.assertEqual(
            [c[0] for c in svc1.record_calls],
            [hid_fail, hid_already, hid_ok],
        )

        # Immediate duplicate scan is suppressed by committed sender_scan_state.
        dup_scan = coordinator1.scan_once()
        self.assertTrue(dup_scan["ok"])
        self.assertFalse(dup_scan["scanned"])
        self.assertEqual(dup_scan["skipped_reason"], "scan_interval")
        self.assertEqual(dup_scan["admitted"], [])

        # Real close and reopen: verify durable state and dedup across restart.
        store1.close()
        store2 = self._open_store(db_path)
        svc2 = handoff.OfflineHandoffService(store2, clock)
        runtime2 = watchdog.OfflineH1Runtime(
            service=svc2,
            principal_resolver=lambda: owner_ctx,
        )
        ctx2 = _SyntheticPluginContext()
        coordinator2 = watchdog.register_h1_tools(ctx2, offline_runtime=runtime2)

        fail_attempts = store2.list_attempts(hid_fail)
        self.assertEqual(len(fail_attempts), 2)
        self.assertEqual(fail_attempts[1].status, "in_flight")
        self.assertIsNone(fail_attempts[1].outcome_detail)

        already_attempts = store2.list_attempts(hid_already)
        self.assertEqual(len(already_attempts), 2)
        self.assertEqual(already_attempts[1].status, "unknown")
        self.assertEqual(already_attempts[1].outcome_detail, "prior_scan_resolution")

        ok_attempts = store2.list_attempts(hid_ok)
        self.assertEqual(len(ok_attempts), 2)
        self.assertEqual(ok_attempts[1].status, "failed")
        self.assertEqual(ok_attempts[1].outcome_detail, "route_unavailable")

        self.assertEqual(len(store2.list_attempts(hid_acked)), 1)

        # Still suppressed within 600s scan interval after reopen.
        clock.advance(300)
        scan_reopen_early = coordinator2.scan_once()
        self.assertTrue(scan_reopen_early["ok"])
        self.assertFalse(scan_reopen_early["scanned"])
        self.assertEqual(scan_reopen_early["skipped_reason"], "scan_interval")

        # After cooldown (+1200s total): hid_fail suppressed by in_flight, hid_already & hid_ok reach cap #3.
        clock.advance(900)
        scan_reopen_due = coordinator2.scan_once()
        self.assertTrue(scan_reopen_due["ok"], scan_reopen_due)
        self.assertTrue(scan_reopen_due["scanned"])
        self.assertFalse(scan_reopen_due["decisions"][hid_fail]["admitted"])
        self.assertEqual(scan_reopen_due["decisions"][hid_fail]["reason"], "in_flight")
        self.assertFalse(scan_reopen_due["decisions"][hid_acked]["admitted"])
        self.assertEqual(scan_reopen_due["decisions"][hid_acked]["reason"], "acked")
        self.assertEqual(
            {item["handoff_id"] for item in scan_reopen_due["admitted"]},
            {hid_already, hid_ok},
        )
        self.assertEqual(len(store2.list_attempts(hid_fail)), 2)
        self.assertEqual(len(store2.list_attempts(hid_already)), 3)
        self.assertEqual(len(store2.list_attempts(hid_ok)), 3)

    def test_10_scan_once_validates_bound_scope_before_writes_against_valid_control(
        self,
    ) -> None:
        """Reject default board and malformed task_id in scan_once before any DB write vs valid control."""
        import handoff
        import watchdog

        db_path = self._db_path("scan_scope_validation.sqlite3")
        store = self._open_store(db_path)
        clock = handoff.SyntheticClock(1_700_060_000)
        svc = handoff.OfflineHandoffService(store, clock)

        default_board = "default"
        default_task = "t_ee000013"
        malformed_task = "malformed-task-014"
        upper_board = "Board-Upper"
        upper_task = "t_ee000016"
        valid_task = "t_ff000015"

        for b_id, t_id in (
            (default_board, default_task),
            (SYN_BOARD, malformed_task),
            (upper_board, upper_task),
            (SYN_BOARD, valid_task),
        ):
            store.seed_task(
                board_id=b_id,
                tenant_id=SYN_TENANT,
                task_id=t_id,
                current_manual_run_id=1,
                owner_id=SYN_OWNER,
                status="running",
                claim_token=f"claim-{t_id}",
                eligible_recipients=(SYN_RECIPIENT,),
                personas=(SYN_PERSONA,),
            )

        grants = frozenset({handoff.GRANT_HANDOFF_SEND, handoff.GRANT_REMINDER_SCAN})
        ctx_default = self._make_principal(
            SYN_OWNER, board_id=default_board, task_id=default_task, grants=grants
        )
        ctx_malformed = self._make_principal(
            SYN_OWNER, board_id=SYN_BOARD, task_id=malformed_task, grants=grants
        )
        ctx_upper = self._make_principal(
            SYN_OWNER, board_id=upper_board, task_id=upper_task, grants=grants
        )
        ctx_valid = self._make_principal(
            SYN_OWNER, board_id=SYN_BOARD, task_id=valid_task, grants=grants
        )
        ctx_zero_run = self._make_principal(
            SYN_OWNER,
            board_id=SYN_BOARD,
            task_id=valid_task,
            manual_run_id=0,
            grants=grants,
        )

        # Seed genuinely due unacknowledged handoffs on every scope so writes would occur if unguarded.
        def seed_due_handoff(pctx, req_id: str) -> str:
            res = svc.create_handoff(
                pctx,
                {
                    "request_id": req_id,
                    "recipient_id": SYN_RECIPIENT,
                    "report_kind": "intermediate",
                    "summary": f"Due handoff {req_id}",
                    "completed": "Seeded",
                    "remaining": "Await ack",
                    "next_action": "Ack",
                    "artifacts": (),
                },
            )
            assert res.notification.admitted and res.notification.attempt_id is not None
            svc.record_attempt_result(
                pctx,
                handoff_id=res.handoff_id,
                attempt_id=res.notification.attempt_id,
                outcome="failed",
                detail=watchdog.ROUTE_UNAVAILABLE_DETAIL,
            )
            return res.handoff_id

        hid_default = seed_due_handoff(ctx_default, "req-scope-default")
        hid_malformed = seed_due_handoff(ctx_malformed, "req-scope-malformed")
        hid_upper = seed_due_handoff(ctx_upper, "req-scope-upper")

        active = [ctx_valid]
        runtime = watchdog.OfflineH1Runtime(
            service=svc,
            principal_resolver=lambda: active[0],
        )
        plugin_ctx = _SyntheticPluginContext()
        coordinator = watchdog.register_h1_tools(plugin_ctx, offline_runtime=runtime)

        # Create valid control through actual registered product handler.
        created_valid = plugin_ctx.call(
            "kanban_handoff",
            {
                "board": SYN_BOARD,
                "task_id": valid_task,
                "run_id": 1,
                "request_id": "req-scope-valid",
                "recipient": SYN_RECIPIENT,
                "report": "intermediate",
                "summary": "Valid control handoff",
                "completed": "Prepared",
                "remaining": "Await ack",
                "next_action": "Ack",
                "artifacts": ["docs/valid.md"],
            },
        )
        self.assertTrue(created_valid["ok"], created_valid)
        hid_valid = created_valid["persistence"]["handoff_id"]

        def read_scan_state(board_id: str, task_id: str):
            with contextlib.closing(sqlite3.connect(db_path)) as conn:
                row = conn.execute(
                    """
                    SELECT last_scan_at FROM sender_scan_state
                    WHERE board_id = ? AND tenant_id = ? AND task_id = ?
                    """,
                    (board_id, SYN_TENANT, task_id),
                ).fetchone()
            return None if row is None else row[0]

        clock.advance(1200)

        # 1. Default board must be rejected before any DB write.
        active[0] = ctx_default
        res_default = coordinator.scan_once()
        self.assertFalse(res_default["ok"], res_default)
        self.assertFalse(res_default["scanned"])
        self.assertEqual(res_default["code"], "validation_error")
        self.assertIsNone(read_scan_state(default_board, default_task))
        self.assertEqual(len(store.list_attempts(hid_default)), 1)

        # 2. Malformed task_id must be rejected before any DB write.
        active[0] = ctx_malformed
        res_malformed = coordinator.scan_once()
        self.assertFalse(res_malformed["ok"], res_malformed)
        self.assertFalse(res_malformed["scanned"])
        self.assertEqual(res_malformed["code"], "validation_error")
        self.assertIsNone(read_scan_state(SYN_BOARD, malformed_task))
        self.assertEqual(len(store.list_attempts(hid_malformed)), 1)

        # 3. Non-lowercase board and non-positive run_id also rejected before writes.
        active[0] = ctx_upper
        res_upper = coordinator.scan_once()
        self.assertFalse(res_upper["ok"], res_upper)
        self.assertFalse(res_upper["scanned"])
        self.assertEqual(res_upper["code"], "validation_error")
        self.assertIsNone(read_scan_state(upper_board, upper_task))
        self.assertEqual(len(store.list_attempts(hid_upper)), 1)

        active[0] = ctx_zero_run
        res_zero = coordinator.scan_once()
        self.assertFalse(res_zero["ok"], res_zero)
        self.assertFalse(res_zero["scanned"])
        self.assertEqual(res_zero["code"], "validation_error")
        self.assertIsNone(read_scan_state(SYN_BOARD, valid_task))
        self.assertEqual(len(store.list_attempts(hid_valid)), 1)

        # 4. Valid control succeeds, updates sender_scan_state, and admits reminder #2.
        active[0] = ctx_valid
        res_valid = coordinator.scan_once()
        self.assertTrue(res_valid["ok"], res_valid)
        self.assertTrue(res_valid["scanned"])
        self.assertEqual(res_valid["scanned_at"], clock.now())
        self.assertEqual(len(res_valid["admitted"]), 1)
        self.assertEqual(res_valid["admitted"][0]["handoff_id"], hid_valid)
        self.assertEqual(res_valid["admitted"][0]["attempt_number"], 2)
        self.assertEqual(res_valid["admitted"][0]["route_status"], "unavailable")
        self.assertEqual(res_valid["admitted"][0]["delivery_status"], "unavailable")
        self.assertFalse(res_valid["admitted"][0]["delivered"])
        self.assertFalse(res_valid["admitted"][0]["transient"])
        self.assertEqual(read_scan_state(SYN_BOARD, valid_task), clock.now())
        self.assertEqual(len(store.list_attempts(hid_valid)), 2)


if __name__ == "__main__":
    unittest.main()
