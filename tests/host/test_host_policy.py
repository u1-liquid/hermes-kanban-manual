"""Host-adapter tests for host_policy.py.

Covers:
- Principal resolution: test_principal_from_profile_home_not_env_pin
  * principal_id = owner captured at register, only while scope_ok holds
  * env-pin-free: never current_profile_name, never HERMES_PROFILE_NAME / HERMES_PROFILE
  * 'custom' rejected
  * principal_id = owner and persona_id is None with no plugin-owned grants or allowlist
    (task-owner integrity and activity_tools opt-in remain distinct from host permissions)
  * tenant_required for null tenant (both direct resolver and H1Coordinator tool call)
- Policy loader: test_policy_absent_keeps_unqualified_binding
  * reads via real ctx.get_config("policy") in isolated homes, only while scope_ok (2) holds
  * version == 2, unique (board, tenant), 'default' never a board, non-null tenant when
    activity_tools is enabled, h1_recipients retired, self_delivery.origin validation
  * absent or invalid policy keeps unqualified_binding on all H1/activity tools
  * retired keys (scanner, scanner_peer, routes, assignees, runner.enabled, any A2A key) not honoured
- Scope checks 1-5: test_scope_requires_owner_served_and_ambient_owner
  * two-profile multiplex fixture with served_profiles in PROCESS home's gateway_state.json
  * ambient != owner -> scope_ambient_mismatch
  * owner not served -> scope_owner_not_served (missing record fails at tick, deferred at register)
  * real PluginHomeMoved -> scope_owner_unresolved
  * HERMES_PLUGIN_HOST_PROCESS=1 and isolation_mode -> scope_isolation_host
  * 'custom' rejected -> scope_owner_unresolved / scope_ambient_mismatch
  * HERMES_SESSION_PROFILE mismatch -> scope_profile_mismatch
  * env pins HERMES_PROFILE_NAME / HERMES_PROFILE set to another profile change nothing
- Pure BoardOrchestratorResolver (HYBRID override blast radius):
  test_resolver_base_override_precedence_fails_closed
  * base only (source=base)
  * override wins (that board source=override, others source=base)
  * HYBRID invalid override:
    - whole-section void: unknown board slug, slug-validation failure, 'default',
      hard-deleted board leftover, non-mapping settings/boards section -> every board
      refused orchestrator_override_invalid with detail naming offending key, zero mapped
    - per-board refusal: unknown/'custom'/non-existent profile or malformed entry
      (not mapping / missing orchestrator_profile) under an EXISTING slug -> only that
      board refused (never falls back to base), other boards resolve normally
    - archived board tombstone counts as existing (inert)
  * base unset (valid override still maps)
  * base invalid (unknown, 'custom', normalize failure)
  * not served (orchestrator_not_served)
  * 'default' accepted as a value
  * pure across two different mappings
  * read_error (FailedConfigRead & raising source -> orchestrator_source_unreadable)
  * never-used sources each set to plausible values
- Compat detectors and static hygiene:
  test_host_policy_compat_detectors_and_static_hygiene
  * normalize_profile_name, profile_exists, isolation_mode + marker,
    served_profiles shape, ctx.sdk_profiles()/PluginHomeMoved, read_error attribute
"""

from __future__ import annotations

import ast
from contextlib import contextmanager
import importlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import types
import unittest
from unittest.mock import patch


REPO_ROOT = Path(__file__).resolve().parents[2]
PKG_NAME = "hermes_kanban_manual_host_policy"

FORBIDDEN_HOST_POLICY_SYMBOLS = (
    "current_profile_name",
    "HERMES_PROFILE_NAME",
    "HERMES_PROFILE",
    "FailedConfigRead",
    "get_profile_dir",
    "profile_is_standalone",
    "PRIVACY_PREFIX",
    "a2a_call",
    "plugins.platforms.a2a",
    ".dispatcher.lock",
    ".dispatch.lock",
    "kanban_db_connect",
    "plugin_data_dir",
    "plugin_db",
    "open_db",
    "apply_wal_with_fallback",
    "read_raw_config",
    "read_user_config_raw",
)


def _temp_base_dir() -> str:
    base = os.environ.get("TMPDIR") or os.environ.get("HOME")
    if not base or not os.path.isdir(base):
        raise RuntimeError(f"Expected valid TMPDIR/HOME directory, got {base!r}")
    return base


def _load_package():
    pkg = sys.modules.get(PKG_NAME)
    if pkg is None:
        spec = importlib.util.spec_from_file_location(
            PKG_NAME,
            REPO_ROOT / "__init__.py",
            submodule_search_locations=[str(REPO_ROOT)],
        )
        if spec is None or spec.loader is None:
            raise ImportError(f"Cannot load plugin package from {REPO_ROOT}")
        pkg = importlib.util.module_from_spec(spec)
        sys.modules[PKG_NAME] = pkg
        spec.loader.exec_module(pkg)
    return pkg


def _import_host_policy():
    _load_package()
    return importlib.import_module(f"{PKG_NAME}.host_policy")


def _import_card_predicate():
    _load_package()
    return importlib.import_module(f"{PKG_NAME}.card_predicate")


def _import_handoff():
    _load_package()
    return importlib.import_module(f"{PKG_NAME}.handoff")


def _import_watchdog():
    _load_package()
    return importlib.import_module(f"{PKG_NAME}.watchdog")


def _clear_host_caches() -> None:
    from gateway import session_context
    from hermes_cli import config as hconfig
    from hermes_cli import config_effective
    from hermes_cli import plugins as hplugins
    from hermes_constants import reset_hermes_home_key_cache

    hplugins._reset_plugin_managers_for_tests()
    hconfig._LOAD_CONFIG_CACHE.clear()
    hconfig._RAW_CONFIG_CACHE.clear()
    hconfig._LAST_EXPANDED_CONFIG_BY_PATH.clear()
    config_effective._EFFECTIVE_CACHE.clear()
    config_effective._LAST_GOOD_USER_RAW.clear()
    config_effective._RAW_RECOVERED.clear()
    session_context.reset_session_vars()
    reset_hermes_home_key_cache()


class _FakeToolContext:
    """Minimal context capturing watchdog.register_h1_tools registrations."""

    def __init__(self) -> None:
        self.tools: dict[str, dict[str, object]] = {}

    def register_tool(self, **kwargs: object) -> None:
        self.tools[str(kwargs["name"])] = dict(kwargs)

    def call(self, name: str, args: object) -> dict[str, object]:
        handler = self.tools[name]["handler"]
        assert callable(handler)
        raw = handler(args)
        assert isinstance(raw, str)
        parsed = json.loads(raw)
        assert isinstance(parsed, dict)
        return parsed


class HostPolicyTests(unittest.TestCase):
    """host_policy.py tests in isolated TMPDIR multiplex fixtures."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(dir=_temp_base_dir(), prefix="hostpol_")
        self.addCleanup(self._tmp.cleanup)
        self._root = Path(self._tmp.name)
        self._home_dir = self._root / "home"
        self._hermes_home = self._root / "hermes"
        self._home_dir.mkdir(mode=0o700)
        self._hermes_home.mkdir(mode=0o700)

        env_updates = {
            "HOME": str(self._home_dir),
            "HERMES_HOME": str(self._hermes_home),
        }
        self._env_patch = patch.dict(os.environ, env_updates, clear=False)
        self._env_patch.start()
        self.addCleanup(self._env_patch.stop)
        for key in (
            "HERMES_KANBAN_HOME",
            "HERMES_KANBAN_DB",
            "HERMES_KANBAN_BOARD",
            "HERMES_KANBAN_TASK",
            "HERMES_PROFILE",
            "HERMES_PROFILE_NAME",
            "HERMES_PLUGIN_HOST_PROCESS",
            "HERMES_SESSION_PROFILE",
            "_HERMES_GATEWAY",
            "HERMES_GATEWAY_SESSION",
        ):
            os.environ.pop(key, None)

        _clear_host_caches()
        self.addCleanup(_clear_host_caches)

    def _write_yaml(self, home: Path, text: str) -> Path:
        home.mkdir(parents=True, exist_ok=True, mode=0o700)
        cfg = home / "config.yaml"
        cfg.write_text(text, encoding="utf-8")
        from hermes_cli import config as hconfig
        from hermes_cli import config_effective

        hconfig._LOAD_CONFIG_CACHE.clear()
        hconfig._RAW_CONFIG_CACHE.clear()
        hconfig._LAST_EXPANDED_CONFIG_BY_PATH.clear()
        config_effective._EFFECTIVE_CACHE.clear()
        return cfg

    def _create_profile(self, name: str, config_yaml: str = "model: {}\n") -> Path:
        if name == "default":
            pdir = self._hermes_home
        else:
            pdir = self._hermes_home / "profiles" / name
            pdir.mkdir(parents=True, exist_ok=True, mode=0o700)
        self._write_yaml(pdir, config_yaml)
        return pdir

    def _write_gateway_state(
        self,
        served_profiles: list[str] | object,
        *,
        home: Path | None = None,
    ) -> Path:
        target_home = self._hermes_home if home is None else home
        target_home.mkdir(parents=True, exist_ok=True, mode=0o700)
        state_path = target_home / "gateway_state.json"
        payload = {
            "kind": "gateway",
            "pid": os.getpid(),
            "gateway_state": "running",
            "served_profiles": served_profiles,
        }
        state_path.write_text(json.dumps(payload), encoding="utf-8")
        return state_path

    def _publish_gateway_host(self) -> object:
        from hermes_cli import plugins as hplugins

        marker = object()
        hplugins.publish_gateway_message_host(marker, lambda *a, **k: False)
        self.addCleanup(hplugins.clear_published_gateway_message_host, marker)
        return marker

    @contextmanager
    def _profile_scope(self, profile_home: Path | None):
        """Enter a profile scope via contextvar override (never mutating HERMES_HOME)."""
        from hermes_constants import reset_hermes_home_override, set_hermes_home_override

        token = set_hermes_home_override(profile_home)
        try:
            yield
        finally:
            reset_hermes_home_override(token)

    def _make_plugin_context(self, profile_home: Path | None):
        """Build a real host PluginContext under the given profile home's manager."""
        from hermes_cli import plugins as hplugins
        from hermes_cli.plugins_manifest import PluginManifest

        manifest = PluginManifest(
            name="hermes-kanban-manual",
            version="0.1.0",
            source="user",
            path=str(REPO_ROOT),
        )
        with self._profile_scope(profile_home):
            mgr = hplugins.get_plugin_manager()
            return hplugins.PluginContext(manifest, mgr)

    def _make_snapshot(
        self,
        *,
        board: str = "personal",
        tenant: str | None = "personal",
        task_id: str = "t_4a1b2c01",
        run_id: int = 242,
        assignee: str = "worker_a",
        task_status: str = "running",
        run_status: str = "running",
        run_ended_at: int | None = None,
        board_archived: bool = False,
    ):
        cp = _import_card_predicate()
        task = cp.TaskRow(
            id=task_id,
            status=task_status,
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
            status=run_status,
            profile=assignee,
            claim_lock=f"manual:{assignee}",
            started_at=1_700_000_000,
            ended_at=run_ended_at,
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
            board_archived=board_archived,
        )

    def _valid_policy_yaml(
        self,
        *,
        board: str = "personal",
        tenant: str | None = "personal",
        activity_tools: bool = True,
        origin_platform: str | None = "slack",
        origin_chat_id: str | None = "C01TEST",
        origin_profile: str | None = None,
    ) -> str:
        tenant_yaml = "null" if tenant is None else tenant
        lines = [
            "plugins:",
            "  entries:",
            "    hermes-kanban-manual:",
            "      settings:",
            "        policy:",
            "          version: 2",
            "          boards:",
            f"            - board: {board}",
            f"              tenant: {tenant_yaml}",
            f"              activity_tools: {'true' if activity_tools else 'false'}",
        ]
        if origin_platform is not None and origin_chat_id is not None:
            lines.append("          self_delivery:")
            lines.append("            origin:")
            lines.append(f"              platform: {origin_platform}")
            lines.append(f"              chat_id: {origin_chat_id}")
            if origin_profile is not None:
                lines.append(f"              profile: {origin_profile}")
        return "\n".join(lines) + "\n"

    def test_principal_from_profile_home_not_env_pin(self) -> None:
        """Principal comes from profile home (owner), never env pins or current_profile_name; custom rejected; no plugin grants; tenant_required and task-owner/activity_tools integrity verified."""
        hp = _import_host_policy()
        handoff = _import_handoff()
        wd = _import_watchdog()

        self._publish_gateway_host()
        self._create_profile("default", self._valid_policy_yaml())
        worker_home = self._create_profile(
            "worker_a",
            self._valid_policy_yaml(origin_profile="worker_a"),
        )
        recv_home = self._create_profile(
            "recv_b",
            self._valid_policy_yaml(origin_profile="recv_b"),
        )
        other_home = self._create_profile(
            "other_p",
            self._valid_policy_yaml(origin_profile="other_p"),
        )
        self._write_gateway_state(["default", "worker_a", "recv_b", "other_p"])

        ctx_default = self._make_plugin_context(None)
        ctx_worker = self._make_plugin_context(worker_home)
        ctx_recv = self._make_plugin_context(recv_home)
        ctx_other = self._make_plugin_context(other_home)

        # Capture owners under their own scopes.
        with self._profile_scope(None):
            scope_default = hp.PluginScope.capture_at_register(ctx_default)
        with self._profile_scope(worker_home):
            scope_worker = hp.PluginScope.capture_at_register(ctx_worker)
            pol_worker = hp.load_policy(scope_worker)
        with self._profile_scope(recv_home):
            scope_recv = hp.PluginScope.capture_at_register(ctx_recv)
            pol_recv = hp.load_policy(scope_recv)
        with self._profile_scope(other_home):
            scope_other = hp.PluginScope.capture_at_register(ctx_other)
            pol_other = hp.load_policy(scope_other)

        self.assertEqual(scope_default.owner, "default")
        self.assertEqual(scope_worker.owner, "worker_a")
        self.assertTrue(pol_worker.ok, pol_worker)
        self.assertTrue(pol_recv.ok, pol_recv)
        self.assertTrue(pol_other.ok, pol_other)

        snap_worker = self._make_snapshot(assignee="worker_a", tenant="personal")

        # 1. Env pins HERMES_PROFILE_NAME / HERMES_PROFILE set to another profile MUST NOT change principal_id!
        #    Also confirm current_profile_name is never called even if poisoned.
        with (
            patch.dict(
                os.environ,
                {"HERMES_PROFILE_NAME": "spoofed_env", "HERMES_PROFILE": "spoofed_env2"},
                clear=False,
            ),
            patch(
                "hermes_cli.profiles.current_profile_name",
                side_effect=AssertionError("current_profile_name must never be called"),
            ),
        ):
            # Default profile (no override) would be hijacked by current_profile_name; host_policy must stay 'default'.
            with self._profile_scope(None):
                pol_default = hp.load_policy(scope_default)
                self.assertTrue(pol_default.ok, pol_default)
                snap_def = self._make_snapshot(assignee="default", tenant="personal")
                res_def = hp.resolve_principal_for(
                    scope_default,
                    pol_default.policy,
                    board="personal",
                    task_id="t_4a1b2c01",
                    run_id=242,
                    snapshot_revalidator=lambda b, t, tid: snap_def,
                )
                self.assertTrue(res_def.ok, res_def)
                assert res_def.principal is not None
                self.assertEqual(res_def.principal.principal_id, "default")
                self.assertIsNone(res_def.principal.persona_id)

            # Named profile worker_a resolves owner identity without plugin grants.
            with self._profile_scope(worker_home):
                res_w = hp.resolve_principal_for(
                    scope_worker,
                    pol_worker.policy,
                    board="personal",
                    task_id="t_4a1b2c01",
                    run_id=242,
                    snapshot_revalidator=lambda b, t, tid: snap_worker,
                )
                self.assertTrue(res_w.ok, res_w)
                assert res_w.principal is not None
                self.assertEqual(res_w.principal.principal_id, "worker_a")
                self.assertIsNone(res_w.principal.persona_id)
                self.assertFalse(hasattr(res_w.principal, "grants"))
                self.assertEqual(res_w.principal.scope.board_id, "personal")
                self.assertEqual(res_w.principal.scope.tenant_id, "personal")
                self.assertEqual(res_w.principal.scope.task_id, "t_4a1b2c01")
                self.assertEqual(res_w.principal.scope.manual_run_id, 242)

        # 2. Non-assignee profile resolves its own owner identity without plugin allowlist or grants.
        with self._profile_scope(recv_home):
            res_r = hp.resolve_principal_for(
                scope_recv,
                pol_recv.policy,
                board="personal",
                task_id="t_4a1b2c01",
                run_id=242,
                snapshot_revalidator=lambda b, t, tid: snap_worker,
            )
            self.assertTrue(res_r.ok, res_r)
            assert res_r.principal is not None
            self.assertEqual(res_r.principal.principal_id, "recv_b")
            self.assertIsNone(res_r.principal.persona_id)
            self.assertFalse(hasattr(res_r.principal, "grants"))

        # 3. Non-assignee profile attempting owner-only kanban_progress is still rejected by task-owner integrity.
        with self._profile_scope(other_home):
            db_other = self._root / "act_other.db"
            with handoff.SQLiteHandoffStore(db_other) as store_o:
                store_o.seed_task(
                    board_id="personal",
                    tenant_id="personal",
                    task_id="t_4a1b2c01",
                    current_manual_run_id=242,
                    owner_id="worker_a",
                    status="running",
                    claim_token="manual:worker_a",
                )
                svc_o = handoff.OfflineHandoffService(store_o, handoff.SyntheticClock(1_700_000_100))
                rt_o = hp.build_host_h1_runtime(
                    scope_other,
                    service=svc_o,
                    snapshot_revalidator=lambda b, t, tid: snap_worker,
                )
                self.assertIsNotNone(rt_o)
                tool_ctx_o = _FakeToolContext()
                wd.register_h1_tools(tool_ctx_o, offline_runtime=rt_o, register_unload=False)
                out_o = tool_ctx_o.call(
                    "kanban_progress",
                    {
                        "board": "personal",
                        "task_id": "t_4a1b2c01",
                        "run_id": 242,
                        "evidence": "non-owner write",
                    },
                )
                self.assertFalse(out_o["ok"])
                self.assertEqual(out_o["code"], "unauthorized")

        # 4. Run mismatch or closed run -> refused.
        snap_closed = self._make_snapshot(
            assignee="worker_a", tenant="personal", run_status="done", run_ended_at=1_700_000_500
        )
        with self._profile_scope(worker_home):
            res_stale_run = hp.resolve_principal_for(
                scope_worker,
                pol_worker.policy,
                board="personal",
                task_id="t_4a1b2c01",
                run_id=999,
                snapshot_revalidator=lambda b, t, tid: snap_worker,
            )
            self.assertFalse(res_stale_run.ok)
            self.assertEqual(res_stale_run.code, "unqualified_binding")

            res_closed = hp.resolve_principal_for(
                scope_worker,
                pol_worker.policy,
                board="personal",
                task_id="t_4a1b2c01",
                run_id=242,
                snapshot_revalidator=lambda b, t, tid: snap_closed,
            )
            self.assertFalse(res_closed.ok)
            self.assertEqual(res_closed.code, "unqualified_binding")

        # 5. Null tenant -> tenant_required (both direct resolver and through H1Coordinator).
        snap_null_tenant = self._make_snapshot(assignee="worker_a", tenant=None)
        with self._profile_scope(worker_home):
            res_nt = hp.resolve_principal_for(
                scope_worker,
                pol_worker.policy,
                board="personal",
                task_id="t_4a1b2c01",
                run_id=242,
                snapshot_revalidator=lambda b, t, tid: snap_null_tenant,
            )
            self.assertFalse(res_nt.ok)
            self.assertIsNone(res_nt.principal)
            self.assertEqual(res_nt.code, "tenant_required")
            self.assertEqual(res_nt.reason, "tenant_required")

            db_path = self._root / "act_nt.db"
            with handoff.SQLiteHandoffStore(db_path) as store:
                svc = handoff.OfflineHandoffService(store, handoff.SyntheticClock(1_700_000_100))
                rt = hp.build_host_h1_runtime(
                    scope_worker,
                    service=svc,
                    snapshot_revalidator=lambda b, t, tid: snap_null_tenant,
                )
                self.assertIsNotNone(rt)
                tool_ctx = _FakeToolContext()
                wd.register_h1_tools(tool_ctx, offline_runtime=rt, register_unload=False)
                out = tool_ctx.call(
                    "kanban_progress",
                    {
                        "board": "personal",
                        "task_id": "t_4a1b2c01",
                        "run_id": 242,
                        "evidence": "step 1 done",
                    },
                )
                self.assertFalse(out["ok"])
                self.assertEqual(out["code"], "tenant_required")

        # 6. Ambient mismatch refuses principal resolution even with valid policy.
        with self._profile_scope(other_home):
            res_amb = hp.resolve_principal_for(
                scope_worker,
                pol_worker.policy,
                board="personal",
                task_id="t_4a1b2c01",
                run_id=242,
                snapshot_revalidator=lambda b, t, tid: snap_worker,
            )
            self.assertFalse(res_amb.ok)
            self.assertEqual(res_amb.code, "unqualified_binding")
            self.assertEqual(res_amb.reason, "scope_ambient_mismatch")

        # 7. 'custom' profile home is rejected.
        custom_home = self._root / "custom_outside_profiles"
        self._write_yaml(custom_home, self._valid_policy_yaml())
        ctx_custom = self._make_plugin_context(custom_home)
        with self._profile_scope(custom_home):
            self.assertEqual(ctx_custom.profile_name, "custom")
            scope_custom = hp.PluginScope.capture_at_register(ctx_custom)
            self.assertIsNone(scope_custom.owner)
            sres = scope_custom.scope_ok()
            self.assertFalse(sres.ok)
            self.assertEqual(sres.reason, "scope_owner_unresolved")
            res_custom = hp.resolve_principal_for(
                scope_custom,
                pol_worker.policy,
                board="personal",
                task_id="t_4a1b2c01",
                run_id=242,
                snapshot_revalidator=lambda b, t, tid: snap_worker,
            )
            self.assertFalse(res_custom.ok)
            self.assertEqual(res_custom.code, "unqualified_binding")
            self.assertEqual(res_custom.reason, "scope_owner_unresolved")

    def test_policy_absent_keeps_unqualified_binding(self) -> None:
        """Policy loader: real ctx.get_config('policy') gated by scope_ok (2); validates schema, self_delivery, retired keys; absent/invalid keeps unqualified_binding."""
        hp = _import_host_policy()
        handoff = _import_handoff()
        wd = _import_watchdog()

        self._publish_gateway_host()
        self._create_profile("default", "model: {}\n")
        orch_home = self._create_profile("orch", "model: {}\n")
        other_home = self._create_profile("other_p", self._valid_policy_yaml())
        self._write_gateway_state(["default", "orch", "other_p"])

        ctx_orch = self._make_plugin_context(orch_home)
        with self._profile_scope(orch_home):
            scope_orch = hp.PluginScope.capture_at_register(ctx_orch)

        # 1. Absent policy -> unqualified_binding, and all H1/activity tools stay unqualified_binding.
        with self._profile_scope(orch_home):
            res_absent = hp.load_policy(scope_orch)
            self.assertFalse(res_absent.ok)
            self.assertIsNone(res_absent.policy)
            self.assertEqual(res_absent.code, "unqualified_binding")
            self.assertEqual(res_absent.reason, "policy_absent")

            db_path = self._root / "act_absent.db"
            with handoff.SQLiteHandoffStore(db_path) as store:
                svc = handoff.OfflineHandoffService(store, handoff.SyntheticClock(1_700_000_000))
                rt_none = hp.build_host_h1_runtime(scope_orch, service=svc)
                self.assertIsNone(rt_none)
                tool_ctx = _FakeToolContext()
                wd.register_h1_tools(tool_ctx, offline_runtime=rt_none, register_unload=False)

                calls = (
                    (
                        "kanban_handoff",
                        {
                            "board": "personal",
                            "task_id": "t_4a1b2c01",
                            "run_id": 1,
                            "request_id": "req-1",
                            "recipient": "recv_b",
                            "report": "intermediate",
                            "summary": "s",
                            "completed": "c",
                            "remaining": "r",
                            "next_action": "n",
                        },
                    ),
                    (
                        "kanban_ack",
                        {
                            "board": "personal",
                            "task_id": "t_4a1b2c01",
                            "run_id": 1,
                            "handoff_id": "h1_abc",
                        },
                    ),
                    (
                        "kanban_progress",
                        {
                            "board": "personal",
                            "task_id": "t_4a1b2c01",
                            "run_id": 1,
                            "evidence": "done step",
                        },
                    ),
                    (
                        "kanban_manual_heartbeat",
                        {
                            "board": "personal",
                            "task_id": "t_4a1b2c01",
                            "run_id": 1,
                            "note": "alive",
                        },
                    ),
                )
                for tool_name, args in calls:
                    resp = tool_ctx.call(tool_name, args)
                    self.assertFalse(resp["ok"], tool_name)
                    self.assertEqual(resp["code"], "unqualified_binding", tool_name)

        # 2. Valid policy loaded via real ctx.get_config("policy"), with both omitted and matching origin.profile.
        self._write_yaml(
            orch_home,
            self._valid_policy_yaml(
                board="personal",
                tenant="personal",
                activity_tools=True,
                origin_platform="slack",
                origin_chat_id="C09TEST",
                origin_profile=None,
            ),
        )
        with self._profile_scope(orch_home):
            res_ok = hp.load_policy(scope_orch)
            self.assertTrue(res_ok.ok, res_ok)
            assert res_ok.policy is not None
            self.assertEqual(res_ok.policy.version, 2)
            self.assertEqual(res_ok.policy.owner, "orch")
            self.assertEqual(res_ok.policy.board_names(), ("personal",))
            bpol = res_ok.policy.find_board_entry("personal", "personal")
            self.assertIsNotNone(bpol)
            assert bpol is not None
            self.assertFalse(hasattr(bpol, "h1_recipients"))
            self.assertTrue(bpol.activity_tools)
            self.assertIsNotNone(res_ok.policy.self_delivery)
            assert res_ok.policy.self_delivery is not None
            self.assertEqual(res_ok.policy.self_delivery.platform, "slack")
            self.assertEqual(res_ok.policy.self_delivery.chat_id, "C09TEST")
            self.assertIsNone(res_ok.policy.self_delivery.profile)

        # Matching origin.profile == owner passes; non-orchestrator without self_delivery also passes.
        self._write_yaml(
            orch_home,
            self._valid_policy_yaml(origin_profile="orch"),
        )
        with self._profile_scope(orch_home):
            res_match = hp.load_policy(scope_orch)
            self.assertTrue(res_match.ok, res_match)
            assert res_match.policy is not None and res_match.policy.self_delivery is not None
            self.assertEqual(res_match.policy.self_delivery.profile, "orch")

        # Stale-only board (activity_tools: false) may have null tenant, and self_delivery may be absent.
        self._write_yaml(
            orch_home,
            self._valid_policy_yaml(
                board="staleonly",
                tenant=None,
                activity_tools=False,
                origin_platform=None,
                origin_chat_id=None,
            ),
        )
        with self._profile_scope(orch_home):
            res_stale = hp.load_policy(scope_orch)
            self.assertTrue(res_stale.ok, res_stale)
            assert res_stale.policy is not None
            self.assertIsNone(res_stale.policy.self_delivery)
            self.assertIsNone(res_stale.policy.boards[0].tenant)

        # 3. Scope gate: load_policy MUST NOT call ctx.get_config("policy") when ambient != owner.
        self._write_yaml(orch_home, self._valid_policy_yaml())
        with (
            self._profile_scope(other_home),
            patch.object(
                ctx_orch,
                "get_config",
                side_effect=AssertionError("ctx.get_config must not be called when scope_ok (2) fails"),
            ),
        ):
            res_wrong_amb = hp.load_policy(scope_orch)
            self.assertFalse(res_wrong_amb.ok)
            self.assertEqual(res_wrong_amb.code, "unqualified_binding")
            self.assertEqual(res_wrong_amb.reason, "scope_ambient_mismatch")

        # 4. Invalid policy cases via real ctx.get_config("policy") -> all fail closed with unqualified_binding.
        invalid_yamls: list[tuple[str, str]] = [
            (
                "wrong_version_1",
                "plugins:\n  entries:\n    hermes-kanban-manual:\n      settings:\n        policy:\n"
                "          version: 1\n          boards:\n            - board: personal\n              tenant: personal\n",
            ),
            (
                "bool_version",
                "plugins:\n  entries:\n    hermes-kanban-manual:\n      settings:\n        policy:\n"
                "          version: true\n          boards:\n            - board: personal\n              tenant: personal\n",
            ),
            (
                "default_as_board",
                self._valid_policy_yaml(board="default", tenant="personal"),
            ),
            (
                "bad_board_slug",
                self._valid_policy_yaml(board="../escape", tenant="personal"),
            ),
            (
                "duplicate_board_tenant",
                "plugins:\n  entries:\n    hermes-kanban-manual:\n      settings:\n        policy:\n"
                "          version: 2\n          boards:\n"
                "            - board: personal\n              tenant: t1\n              activity_tools: true\n"
                "            - board: personal\n              tenant: t1\n              activity_tools: false\n",
            ),
            (
                "null_tenant_with_activity_tools",
                self._valid_policy_yaml(tenant=None, activity_tools=True),
            ),
            (
                "self_delivery_origin_not_mapping",
                "plugins:\n  entries:\n    hermes-kanban-manual:\n      settings:\n        policy:\n"
                "          version: 2\n          boards:\n            - board: personal\n              tenant: personal\n"
                "          self_delivery:\n            origin: not-a-mapping\n",
            ),
            (
                "self_delivery_empty_platform",
                self._valid_policy_yaml(origin_platform='""', origin_chat_id="C1"),
            ),
            (
                "self_delivery_empty_chat_id",
                self._valid_policy_yaml(origin_platform="slack", origin_chat_id='"   "'),
            ),
            (
                "self_delivery_foreign_profile",
                self._valid_policy_yaml(origin_profile="other_p"),
            ),
            (
                "self_delivery_custom_profile",
                self._valid_policy_yaml(origin_profile="custom"),
            ),
        ]

        # 5. Retired keys (scanner, scanner_peer, routes, assignees, runner.enabled, any A2A key) MUST NOT be honoured.
        retired_yamls: list[tuple[str, str]] = [
            (
                "retired_scanner",
                self._valid_policy_yaml() + "          scanner: orch\n",
            ),
            (
                "retired_scanner_peer",
                self._valid_policy_yaml() + "          scanner_peer: other_p\n",
            ),
            (
                "retired_routes",
                self._valid_policy_yaml() + "          routes:\n            worker_a: http://127.0.0.1:9999\n",
            ),
            (
                "retired_assignees_top",
                self._valid_policy_yaml() + "          assignees: [worker_a]\n",
            ),
            (
                "retired_assignees_board",
                "plugins:\n  entries:\n    hermes-kanban-manual:\n      settings:\n        policy:\n"
                "          version: 2\n          boards:\n"
                "            - board: personal\n              tenant: personal\n              assignees: [worker_a]\n",
            ),
            (
                "retired_runner_enabled",
                self._valid_policy_yaml() + "          runner:\n            enabled: true\n",
            ),
            (
                "retired_a2a_agents",
                self._valid_policy_yaml() + "          a2a_agents:\n            orch: {}\n",
            ),
            (
                "retired_a2a_board_key",
                "plugins:\n  entries:\n    hermes-kanban-manual:\n      settings:\n        policy:\n"
                "          version: 2\n          boards:\n"
                "            - board: personal\n              tenant: personal\n              a2a_peer: orch\n",
            ),
            (
                "retired_h1_recipients_board",
                "plugins:\n  entries:\n    hermes-kanban-manual:\n      settings:\n        policy:\n"
                "          version: 2\n          boards:\n"
                "            - board: personal\n              tenant: personal\n              h1_recipients: [recv_b]\n",
            ),
        ]

        with self._profile_scope(orch_home):
            for label, yaml_text in (*invalid_yamls, *retired_yamls):
                self._write_yaml(orch_home, yaml_text)
                res = hp.load_policy(scope_orch)
                self.assertFalse(res.ok, f"Expected invalid policy refusal for {label}: {res}")
                self.assertIsNone(res.policy, label)
                self.assertEqual(res.code, "unqualified_binding", label)

        # 6. A settings.boards key in a non-default profile is ignored by load_policy (does not interfere or get read as policy).
        self._write_yaml(
            orch_home,
            self._valid_policy_yaml()
            + "        boards:\n"
            + "          personal:\n"
            + "            orchestrator_profile: other_p\n",
        )
        with self._profile_scope(orch_home):
            res_sibling = hp.load_policy(scope_orch)
            self.assertTrue(res_sibling.ok, res_sibling)

    def test_scope_requires_owner_served_and_ambient_owner(self) -> None:
        """scope_ok() checks 1-5 in a two-profile multiplex fixture with served_profiles in PROCESS home's gateway_state.json."""
        from gateway import session_context

        hp = _import_host_policy()
        self._publish_gateway_host()

        self._create_profile("default", "plugins:\n  isolation: in_process\n")
        orch_home = self._create_profile("orch", "plugins:\n  isolation: in_process\n")
        unserved_home = self._create_profile("unserved_p", "plugins:\n  isolation: in_process\n")
        moved_home = self._create_profile("moved_p", "plugins:\n  isolation: in_process\n")
        custom_home = self._root / "custom_dir"
        self._write_yaml(custom_home, "plugins:\n  isolation: in_process\n")

        # Process home (default) holds gateway_state.json with served_profiles = ["default", "orch", "moved_p"].
        self._write_gateway_state(["default", "orch", "moved_p"])
        # Decoy gateway_state.json inside orch's own profile home claiming unserved_p is served MUST be ignored!
        self._write_gateway_state(["unserved_p"], home=orch_home)
        self._write_gateway_state(["unserved_p"], home=unserved_home)

        ctx_default = self._make_plugin_context(None)
        ctx_orch = self._make_plugin_context(orch_home)
        ctx_unserved = self._make_plugin_context(unserved_home)
        ctx_moved = self._make_plugin_context(moved_home)
        ctx_custom = self._make_plugin_context(custom_home)

        with self._profile_scope(None):
            scope_default = hp.PluginScope.capture_at_register(ctx_default)
            self.assertEqual(scope_default.owner, "default")
            self.assertTrue(scope_default.scope_ok().ok)

        with self._profile_scope(orch_home):
            scope_orch = hp.PluginScope.capture_at_register(ctx_orch)
            self.assertEqual(scope_orch.owner, "orch")
            self.assertEqual(ctx_orch.process_role(), "gateway")
            res_ok = scope_orch.scope_ok()
            self.assertTrue(res_ok.ok, res_ok)
            self.assertEqual(res_ok.reason, "ok")
            self.assertEqual(res_ok.owner, "orch")

        # 1. Env pins HERMES_PROFILE_NAME / HERMES_PROFILE set to another profile change NOTHING.
        with patch.dict(
            os.environ,
            {"HERMES_PROFILE_NAME": "unserved_p", "HERMES_PROFILE": "other_fake"},
            clear=False,
        ):
            with self._profile_scope(None):
                res_def_env = scope_default.scope_ok()
                self.assertTrue(res_def_env.ok, res_def_env)
                self.assertEqual(res_def_env.owner, "default")
            with self._profile_scope(orch_home):
                res_orch_env = scope_orch.scope_ok()
                self.assertTrue(res_orch_env.ok, res_orch_env)
                self.assertEqual(res_orch_env.owner, "orch")

        # 2. Ambient != owner -> scope_ambient_mismatch (default ambient on orch instance, and orch ambient on default instance).
        with self._profile_scope(None):
            res_amb1 = scope_orch.scope_ok()
            self.assertFalse(res_amb1.ok)
            self.assertEqual(res_amb1.reason, "scope_ambient_mismatch")
        with self._profile_scope(orch_home):
            res_amb2 = scope_default.scope_ok()
            self.assertFalse(res_amb2.ok)
            self.assertEqual(res_amb2.reason, "scope_ambient_mismatch")
        with self._profile_scope(custom_home):
            res_amb3 = scope_orch.scope_ok()
            self.assertFalse(res_amb3.ok)
            self.assertEqual(res_amb3.reason, "scope_ambient_mismatch")

        # 3. Owner not served -> scope_owner_not_served (reads process home's gateway_state.json, ignoring unserved_home's decoy).
        with self._profile_scope(unserved_home):
            scope_unserved = hp.PluginScope.capture_at_register(ctx_unserved)
            self.assertEqual(scope_unserved.owner, "unserved_p")
            res_uns = scope_unserved.scope_ok()
            self.assertFalse(res_uns.ok)
            self.assertEqual(res_uns.reason, "scope_owner_not_served")

        # Missing gateway_state.json: deferred at register, fails at tick time.
        state_file = self._hermes_home / "gateway_state.json"
        saved_state = state_file.read_text(encoding="utf-8")
        state_file.unlink()
        try:
            with self._profile_scope(orch_home):
                self.assertTrue(scope_orch.scope_ok(at_register=True).ok)
                res_missing = scope_orch.scope_ok(at_register=False)
                self.assertFalse(res_missing.ok)
                self.assertEqual(res_missing.reason, "scope_owner_not_served")
        finally:
            state_file.write_text(saved_state, encoding="utf-8")

        # 4. Real PluginHomeMoved -> scope_owner_unresolved.
        with self._profile_scope(moved_home):
            scope_moved = hp.PluginScope.capture_at_register(ctx_moved)
            self.assertEqual(scope_moved.owner, "moved_p")
            self.assertTrue(scope_moved.scope_ok().ok)
        # Move the profile dir away after the manager saw it; next sdk_profiles() raises real PluginHomeMoved.
        moved_away = self._root / "relocated_moved_p"
        moved_home.rename(moved_away)
        with self._profile_scope(moved_home):
            res_moved = scope_moved.scope_ok()
            self.assertFalse(res_moved.ok)
            self.assertEqual(res_moved.reason, "scope_owner_unresolved")

        # 5. Host marker HERMES_PLUGIN_HOST_PROCESS=1 and isolation_mode='host' -> scope_isolation_host.
        with self._profile_scope(orch_home):
            with patch.dict(os.environ, {"HERMES_PLUGIN_HOST_PROCESS": "1"}, clear=False):
                res_marker = scope_orch.scope_ok()
                self.assertFalse(res_marker.ok)
                self.assertEqual(res_marker.reason, "scope_isolation_host")

            self._write_yaml(orch_home, "plugins:\n  isolation: host\n")
            res_iso = scope_orch.scope_ok()
            self.assertFalse(res_iso.ok)
            self.assertEqual(res_iso.reason, "scope_isolation_host")
            self._write_yaml(orch_home, "plugins:\n  isolation: in_process\n")
            self.assertTrue(scope_orch.scope_ok().ok)

        # 6. 'custom' rejected at register -> scope_owner_unresolved.
        with self._profile_scope(custom_home):
            scope_custom = hp.PluginScope.capture_at_register(ctx_custom)
            self.assertIsNone(scope_custom.owner)
            res_cust = scope_custom.scope_ok()
            self.assertFalse(res_cust.ok)
            self.assertEqual(res_cust.reason, "scope_owner_unresolved")

        # 7. Session profile check (5): empty passes, matching owner passes, mismatch -> scope_profile_mismatch.
        with self._profile_scope(orch_home):
            tokens = session_context.set_session_vars(profile="orch")
            try:
                self.assertTrue(scope_orch.scope_ok().ok)
            finally:
                session_context.clear_session_vars(tokens)

            tokens2 = session_context.set_session_vars(profile="default")
            try:
                res_sess = scope_orch.scope_ok()
                self.assertFalse(res_sess.ok)
                self.assertEqual(res_sess.reason, "scope_profile_mismatch")
            finally:
                session_context.clear_session_vars(tokens2)

            tokens3 = session_context.set_session_vars(profile="custom")
            try:
                res_sess_c = scope_orch.scope_ok()
                self.assertFalse(res_sess_c.ok)
                self.assertEqual(res_sess_c.reason, "scope_profile_mismatch")
            finally:
                session_context.clear_session_vars(tokens3)

    def test_resolver_base_override_precedence_fails_closed(self) -> None:
        """Pure BoardOrchestratorResolver precedence and HYBRID override blast radius."""
        from hermes_cli.config_read_errors import FailedConfigRead

        hp = _import_host_policy()

        existing_boards = {"alpha", "beta", "gamma", "archived_b"}
        existing_profiles = {"default", "orch_a", "orch_b", "unserved_o", "assignee_p", "proj_p", "ambient_p", "owner_p", "first_served"}
        served = ["first_served", "default", "orch_a", "orch_b", "assignee_p", "proj_p", "ambient_p", "owner_p"]

        def _make_resolver(cfg, *, boards=None, profiles=None, served_set=None):
            bset = existing_boards if boards is None else set(boards)
            pset = existing_profiles if profiles is None else set(profiles)
            sset = served if served_set is None else served_set
            return hp.BoardOrchestratorResolver(
                root_config_source=cfg,
                board_exists=lambda slug: slug in bset,
                profile_exists=lambda prof: prof in pset,
                served_profiles=sset,
            )

        # 1. Base only (source='base').
        cfg_base = {"kanban": {"orchestrator_profile": "orch_a"}}
        r = _make_resolver(cfg_base)
        for slug in ("alpha", "beta"):
            res = r.resolve(slug)
            self.assertEqual(res.status, "mapped")
            self.assertEqual(res.profile, "orch_a")
            self.assertEqual(res.source, "base")
            self.assertEqual(res.reason, "ok")

        # 2. Override wins (alpha -> override orch_b, beta -> base orch_a).
        cfg_override = {
            "kanban": {"orchestrator_profile": "orch_a"},
            "plugins": {
                "entries": {
                    "hermes-kanban-manual": {
                        "settings": {
                            "boards": {
                                "alpha": {"orchestrator_profile": "orch_b"},
                            }
                        }
                    }
                }
            },
        }
        r_ov = _make_resolver(cfg_override)
        res_a = r_ov.resolve("alpha")
        self.assertEqual(res_a.status, "mapped")
        self.assertEqual(res_a.profile, "orch_b")
        self.assertEqual(res_a.source, "override")
        res_b = r_ov.resolve("beta")
        self.assertEqual(res_b.status, "mapped")
        self.assertEqual(res_b.profile, "orch_a")
        self.assertEqual(res_b.source, "base")

        # 3a. HYBRID Class 1 (Whole section void): unknown slug, invalid slug, 'default', non-mapping settings/boards -> EVERY board refused, detail names offending key, zero mapped.
        whole_void_cases: list[tuple[str, dict, str]] = [
            (
                "unknown_board_slug",
                {
                    "kanban": {"orchestrator_profile": "orch_a"},
                    "plugins": {
                        "entries": {
                            "hermes-kanban-manual": {
                                "settings": {
                                    "boards": {
                                        "alpha": {"orchestrator_profile": "orch_b"},
                                        "typo_board": {"orchestrator_profile": "orch_a"},
                                    }
                                }
                            }
                        }
                    },
                },
                "typo_board",
            ),
            (
                "default_board_slug",
                {
                    "kanban": {"orchestrator_profile": "orch_a"},
                    "plugins": {
                        "entries": {
                            "hermes-kanban-manual": {
                                "settings": {
                                    "boards": {
                                        "default": {"orchestrator_profile": "orch_b"},
                                    }
                                }
                            }
                        }
                    },
                },
                "default",
            ),
            (
                "invalid_slug_syntax",
                {
                    "kanban": {"orchestrator_profile": "orch_a"},
                    "plugins": {
                        "entries": {
                            "hermes-kanban-manual": {
                                "settings": {
                                    "boards": {
                                        "../bad": {"orchestrator_profile": "orch_b"},
                                    }
                                }
                            }
                        }
                    },
                },
                "../bad",
            ),
            (
                "non_mapping_boards_section",
                {
                    "kanban": {"orchestrator_profile": "orch_a"},
                    "plugins": {
                        "entries": {
                            "hermes-kanban-manual": {
                                "settings": {
                                    "boards": ["alpha"],
                                }
                            }
                        }
                    },
                },
                "boards",
            ),
            (
                "non_mapping_settings_section",
                {
                    "kanban": {"orchestrator_profile": "orch_a"},
                    "plugins": {
                        "entries": {
                            "hermes-kanban-manual": {
                                "settings": "not-a-mapping",
                            }
                        }
                    },
                },
                "settings",
            ),
        ]
        for label, bad_cfg, expected_key in whole_void_cases:
            r_void = _make_resolver(bad_cfg)
            for slug in ("alpha", "beta", "gamma"):
                res = r_void.resolve(slug)
                self.assertEqual(res.status, "refused", f"{label}/{slug}: {res}")
                self.assertIsNone(res.profile, label)
                self.assertIsNone(res.source, label)
                self.assertEqual(res.reason, "orchestrator_override_invalid", f"{label}/{slug}")
                self.assertIsNotNone(res.detail, label)
                assert res.detail is not None
                self.assertIn(expected_key, res.detail, f"{label}: detail={res.detail!r}")

        # 3b. HYBRID Class 2 (Per-board refusal): unknown/'custom'/non-existent profile or malformed entry under an EXISTING slug
        #     refuses ONLY that board (never falls back to base); OTHER boards resolve normally!
        per_board_bad_entries: list[tuple[str, object]] = [
            ("unknown_profile", {"orchestrator_profile": "ghost_prof"}),
            ("custom_profile", {"orchestrator_profile": "custom"}),
            ("empty_profile", {"orchestrator_profile": ""}),
            ("non_string_profile", {"orchestrator_profile": 42}),
            ("entry_not_mapping", "orch_b"),
            ("missing_orchestrator_profile", {"other_key": "orch_b"}),
        ]
        for label, bad_entry in per_board_bad_entries:
            cfg_pb = {
                "kanban": {"orchestrator_profile": "orch_a"},
                "plugins": {
                    "entries": {
                        "hermes-kanban-manual": {
                            "settings": {
                                "boards": {
                                    "alpha": bad_entry,
                                    "gamma": {"orchestrator_profile": "orch_b"},
                                }
                            }
                        }
                    }
                },
            }
            r_pb = _make_resolver(cfg_pb)
            # Affected board refused, NEVER falls back to base!
            res_bad = r_pb.resolve("alpha")
            self.assertEqual(res_bad.status, "refused", f"{label}: {res_bad}")
            self.assertIsNone(res_bad.profile, label)
            self.assertIsNone(res_bad.source, label)
            self.assertEqual(res_bad.reason, "orchestrator_override_invalid", label)
            self.assertIsNotNone(res_bad.detail, label)
            assert res_bad.detail is not None
            self.assertIn("alpha", res_bad.detail, f"{label}: detail={res_bad.detail!r}")

            # Other boards MUST resolve normally (beta via base, gamma via override)!
            res_beta = r_pb.resolve("beta")
            self.assertEqual(res_beta.status, "mapped", f"{label}/beta: {res_beta}")
            self.assertEqual(res_beta.profile, "orch_a", label)
            self.assertEqual(res_beta.source, "base", label)

            res_gamma = r_pb.resolve("gamma")
            self.assertEqual(res_gamma.status, "mapped", f"{label}/gamma: {res_gamma}")
            self.assertEqual(res_gamma.profile, "orch_b", label)
            self.assertEqual(res_gamma.source, "override", label)

        # 3c. Archived board tombstone still counts as existing (its override entry is inert and does not void section).
        cfg_archived = {
            "kanban": {"orchestrator_profile": "orch_a"},
            "plugins": {
                "entries": {
                    "hermes-kanban-manual": {
                        "settings": {
                            "boards": {
                                "archived_b": {"orchestrator_profile": "orch_b"},
                            }
                        }
                    }
                }
            },
        }
        r_arch = _make_resolver(cfg_archived)
        res_beta_arch = r_arch.resolve("beta")
        self.assertEqual(res_beta_arch.status, "mapped")
        self.assertEqual(res_beta_arch.profile, "orch_a")
        self.assertEqual(res_beta_arch.source, "base")

        # 4. Base unset (missing, non-string, empty, whitespace) -> orchestrator_base_unset; board with valid override STILL maps!
        for bad_base_cfg in (
            {},
            {"kanban": {}},
            {"kanban": {"orchestrator_profile": None}},
            {"kanban": {"orchestrator_profile": ""}},
            {"kanban": {"orchestrator_profile": "   \t  "}},
            {"kanban": {"orchestrator_profile": 123}},
            {
                "kanban": {"orchestrator_profile": ""},
                "plugins": {
                    "entries": {
                        "hermes-kanban-manual": {
                            "settings": {
                                "boards": {"alpha": {"orchestrator_profile": "orch_b"}}
                            }
                        }
                    }
                },
            },
        ):
            r_unset = _make_resolver(bad_base_cfg)
            res_b_unset = r_unset.resolve("beta")
            self.assertEqual(res_b_unset.status, "refused", bad_base_cfg)
            self.assertEqual(res_b_unset.reason, "orchestrator_base_unset", bad_base_cfg)
            if "plugins" in bad_base_cfg:
                res_a_ok = r_unset.resolve("alpha")
                self.assertEqual(res_a_ok.status, "mapped")
                self.assertEqual(res_a_ok.profile, "orch_b")
                self.assertEqual(res_a_ok.source, "override")

        # 5. Base invalid (unknown profile, 'custom', normalize_profile_name failure) -> orchestrator_base_invalid.
        for bad_prof in ("ghost_base", "custom", "../bad_prof"):
            r_inv = _make_resolver({"kanban": {"orchestrator_profile": bad_prof}})
            res_inv = r_inv.resolve("alpha")
            self.assertEqual(res_inv.status, "refused", bad_prof)
            self.assertEqual(res_inv.reason, "orchestrator_base_invalid", bad_prof)

        with patch.object(hp, "normalize_profile_name", side_effect=ValueError("bad norm")):
            r_norm_fail = _make_resolver({"kanban": {"orchestrator_profile": "orch_a"}})
            res_nf = r_norm_fail.resolve("alpha")
            self.assertEqual(res_nf.status, "refused")
            self.assertEqual(res_nf.reason, "orchestrator_base_invalid")

        # 6. Not served -> orchestrator_not_served (both base and override).
        r_ns_base = _make_resolver({"kanban": {"orchestrator_profile": "unserved_o"}})
        res_ns1 = r_ns_base.resolve("alpha")
        self.assertEqual(res_ns1.status, "refused")
        self.assertEqual(res_ns1.reason, "orchestrator_not_served")

        r_ns_ov = _make_resolver(
            {
                "kanban": {"orchestrator_profile": "orch_a"},
                "plugins": {
                    "entries": {
                        "hermes-kanban-manual": {
                            "settings": {
                                "boards": {"alpha": {"orchestrator_profile": "unserved_o"}}
                            }
                        }
                    }
                },
            }
        )
        res_ns2 = r_ns_ov.resolve("alpha")
        self.assertEqual(res_ns2.status, "refused")
        self.assertEqual(res_ns2.reason, "orchestrator_not_served")
        # Beta still resolves via served base.
        self.assertEqual(r_ns_ov.resolve("beta").status, "mapped")

        # 7. 'default' accepted as a value (both base and override, case-insensitive normalization).
        r_def_base = _make_resolver({"kanban": {"orchestrator_profile": "default"}})
        res_db = r_def_base.resolve("alpha")
        self.assertEqual(res_db.status, "mapped")
        self.assertEqual(res_db.profile, "default")
        self.assertEqual(res_db.source, "base")

        r_def_ov = _make_resolver(
            {
                "kanban": {"orchestrator_profile": "orch_a"},
                "plugins": {
                    "entries": {
                        "hermes-kanban-manual": {
                            "settings": {
                                "boards": {"alpha": {"orchestrator_profile": "Default"}}
                            }
                        }
                    }
                },
            }
        )
        res_do = r_def_ov.resolve("alpha")
        self.assertEqual(res_do.status, "mapped")
        self.assertEqual(res_do.profile, "default")
        self.assertEqual(res_do.source, "override")

        # 8. Pure: change between two resolve calls over different mappings takes effect immediately.
        state = {"cfg": {"kanban": {"orchestrator_profile": "orch_a"}}}
        r_pure = _make_resolver(lambda: state["cfg"])
        res_t1 = r_pure.resolve("alpha")
        self.assertEqual((res_t1.status, res_t1.profile, res_t1.source), ("mapped", "orch_a", "base"))

        state["cfg"] = {
            "kanban": {"orchestrator_profile": "orch_a"},
            "plugins": {
                "entries": {
                    "hermes-kanban-manual": {
                        "settings": {"boards": {"alpha": {"orchestrator_profile": "orch_b"}}}
                    }
                }
            },
        }
        res_t2 = r_pure.resolve("alpha")
        self.assertEqual((res_t2.status, res_t2.profile, res_t2.source), ("mapped", "orch_b", "override"))

        # 9. Hard-deleted board leftover voids the WHOLE section!
        live_boards = {"alpha", "beta", "doomed"}
        cfg_hard_del = {
            "kanban": {"orchestrator_profile": "orch_a"},
            "plugins": {
                "entries": {
                    "hermes-kanban-manual": {
                        "settings": {
                            "boards": {
                                "doomed": {"orchestrator_profile": "orch_b"},
                                "alpha": {"orchestrator_profile": "orch_b"},
                            }
                        }
                    }
                }
            },
        }
        r_hd = hp.BoardOrchestratorResolver(
            root_config_source=cfg_hard_del,
            board_exists=lambda slug: slug in live_boards,
            profile_exists=lambda prof: prof in existing_profiles,
            served_profiles=served,
        )
        self.assertEqual(r_hd.resolve("alpha").status, "mapped")
        live_boards.remove("doomed")
        for slug in ("alpha", "beta"):
            res_after_del = r_hd.resolve(slug)
            self.assertEqual(res_after_del.status, "refused", slug)
            self.assertEqual(res_after_del.reason, "orchestrator_override_invalid", slug)
            assert res_after_del.detail is not None
            self.assertIn("doomed", res_after_del.detail)

        # 10. read_error (FailedConfigRead dict subclass AND raising source) -> every board orchestrator_source_unreadable.
        failed_cfg = FailedConfigRead(
            {"kanban": {"orchestrator_profile": "orch_a"}},
            error=ValueError("yaml syntax error"),
            fallback="last_known_good",
        )
        r_fail_attr = _make_resolver(failed_cfg)
        for slug in ("alpha", "beta"):
            res_f = r_fail_attr.resolve(slug)
            self.assertEqual(res_f.status, "refused")
            self.assertEqual(res_f.reason, "orchestrator_source_unreadable")

        r_fail_exc = _make_resolver(lambda: (_ for _ in ()).throw(RuntimeError("root unreadable")))
        for slug in ("alpha", "beta"):
            res_e = r_fail_exc.resolve(slug)
            self.assertEqual(res_e.status, "refused")
            self.assertEqual(res_e.reason, "orchestrator_source_unreadable")

        # 11. Never-used sources each set to plausible values MUST NEVER be used!
        #     Set non-default home config, ambient profile, card assignee, project_profile, owner, first_served.
        ambient_home = self._create_profile(
            "ambient_p",
            "kanban:\n  orchestrator_profile: ambient_p\n"
            "plugins:\n  entries:\n    hermes-kanban-manual:\n      settings:\n        boards:\n"
            "          alpha:\n            orchestrator_profile: ambient_p\n",
        )
        self._create_profile("owner_p", "kanban:\n  orchestrator_profile: owner_p\n")
        decoy_snapshot = types.SimpleNamespace(
            board_identity="alpha",
            tenant="personal",
            task=types.SimpleNamespace(id="t_1", assignee="assignee_p"),
            project_profile="proj_p",
            owner="owner_p",
        )
        with self._profile_scope(ambient_home):
            # With root base unset -> MUST refuse orchestrator_base_unset, never pick any decoy!
            r_no_fallback = _make_resolver({"kanban": {"orchestrator_profile": ""}})
            res_nf2 = r_no_fallback.resolve("alpha", board_snapshot=decoy_snapshot)
            self.assertEqual(res_nf2.status, "refused")
            self.assertEqual(res_nf2.reason, "orchestrator_base_unset")
            self.assertIsNone(res_nf2.profile)

            # With root base set to orch_a -> maps ONLY to orch_a, ignoring every decoy!
            r_only_root = _make_resolver({"kanban": {"orchestrator_profile": "orch_a"}})
            res_or = r_only_root.resolve("alpha", board_snapshot=decoy_snapshot)
            self.assertEqual(res_or.status, "mapped")
            self.assertEqual(res_or.profile, "orch_a")
            self.assertEqual(res_or.source, "base")

    def test_host_policy_compat_detectors_and_static_hygiene(self) -> None:
        """Compat detectors for unpublished host couplings + static import/symbol hygiene."""
        from hermes_cli import config_read_errors, plugin_isolation, plugins as hplugins, profiles
        from gateway import status as gw_status

        hp = _import_host_policy()

        # 1. Static hygiene on host_policy.py.
        src_path = Path(hp.__file__).resolve()
        self.assertEqual(src_path, REPO_ROOT / "host_policy.py")
        src = src_path.read_text(encoding="utf-8")
        self.assertNotIn("if __package__", src, "New module must use package-relative imports only")
        for sym in FORBIDDEN_HOST_POLICY_SYMBOLS:
            self.assertNotIn(sym, src, f"Forbidden symbol {sym!r} in host_policy.py")

        tree = ast.parse(src, filename=str(src_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                if node.module in ("card_predicate", "episode_ledger", "handoff", "watchdog", "host_store", "host_board"):
                    self.assertGreater(node.level, 0, f"Sibling import must be package-relative: {node.module}")

        # 2. Compat: hermes_cli.profiles.normalize_profile_name.
        self.assertEqual(hp.check_normalize_profile_name_compat(), (True, "ok"))
        self.assertEqual(profiles.normalize_profile_name("Default"), "default")
        self.assertEqual(profiles.normalize_profile_name("  Orch_1 "), "orch_1")
        with self.assertRaises(ValueError):
            profiles.normalize_profile_name(123)  # type: ignore[arg-type]
        self.assertFalse(hp.check_normalize_profile_name_compat(types.SimpleNamespace())[0])

        # 3. Compat: hermes_cli.profiles.profile_exists (root-anchored even under profile override).
        self.assertEqual(hp.check_profile_exists_compat(), (True, "ok"))
        alice_home = self._create_profile("alice_c")
        bob_home = self._create_profile("bob_c")
        with self._profile_scope(bob_home):
            self.assertTrue(profiles.profile_exists("default"))
            self.assertTrue(profiles.profile_exists("alice_c"))
            self.assertTrue(profiles.profile_exists("bob_c"))
            self.assertFalse(profiles.profile_exists("nonexistent_c"))
            self.assertFalse(profiles.profile_exists("../escape"))
        shutil.rmtree(alice_home)
        self.assertFalse(profiles.profile_exists("alice_c"))
        self.assertFalse(hp.check_profile_exists_compat(types.SimpleNamespace())[0])

        # 4. Compat: hermes_cli.plugin_isolation.isolation_mode + HERMES_PLUGIN_HOST_PROCESS marker.
        self.assertEqual(hp.check_isolation_compat(), (True, "ok"))
        self.assertEqual(plugin_isolation.HOST_PROCESS_ENV, "HERMES_PLUGIN_HOST_PROCESS")
        with patch.dict(os.environ, {"HERMES_PLUGIN_HOST_PROCESS": "1"}, clear=False):
            # Inside host process, isolation_mode() returns in_process unconditionally — proving marker is required!
            self.assertEqual(
                plugin_isolation.isolation_mode({"plugins": {"isolation": "host"}}),
                "in_process",
            )
        self.assertEqual(
            plugin_isolation.isolation_mode({"plugins": {"isolation": "host"}}),
            "host",
        )
        self.assertFalse(hp.check_isolation_compat(types.SimpleNamespace())[0])

        # 5. Compat: served_profiles shape via gateway.status.read_runtime_status() in PROCESS home.
        self.assertEqual(hp.check_served_profiles_compat(), (True, "ok"))
        self._write_gateway_state(["default", "bob_c"])
        with self._profile_scope(bob_home):
            st = gw_status.read_runtime_status()
            self.assertIsInstance(st, dict)
            assert st is not None
            self.assertEqual(st.get("served_profiles"), ["default", "bob_c"])
        self.assertFalse(hp.check_served_profiles_compat(types.SimpleNamespace())[0])

        # 6. Compat: ctx.sdk_profiles() / PluginHomeMoved.
        self._publish_gateway_host()
        ctx_bob = self._make_plugin_context(bob_home)
        with self._profile_scope(bob_home):
            self.assertEqual(hp.check_sdk_profiles_compat(ctx_bob), (True, "ok"))
            names, active = ctx_bob.sdk_profiles()
            self.assertIsInstance(names, list)
            self.assertEqual(active, "bob_c")
            self.assertEqual(ctx_bob.process_role(), "gateway")
        self.assertTrue(issubclass(hplugins.PluginHomeMoved, Exception))
        self.assertFalse(hp.check_sdk_profiles_compat(ctx_bob, types.SimpleNamespace())[0])

        # 7. Compat: read_error attribute on real FailedConfigRead (without host_policy importing FailedConfigRead).
        sample_failed = config_read_errors.FailedConfigRead(
            {"kanban": {"orchestrator_profile": "default"}},
            error=ValueError("broken yaml"),
            fallback="defaults",
        )
        self.assertTrue(hp.has_read_error(sample_failed))
        self.assertFalse(hp.has_read_error({"kanban": {"orchestrator_profile": "default"}}))
        self.assertEqual(hp.check_read_error_attr_compat(sample_failed), (True, "ok"))
        self.assertFalse(hp.check_read_error_attr_compat({})[0])

        # Aggregated compat check passes on live isolated host.
        with self._profile_scope(bob_home):
            summary = hp.check_policy_host_compat(ctx_bob)
            for name, (ok, reason) in summary.items():
                self.assertTrue(ok, f"Compat check {name!r} failed: {reason}")


if __name__ == "__main__":
    unittest.main()
