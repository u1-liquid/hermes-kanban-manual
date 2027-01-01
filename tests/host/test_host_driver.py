"""Host-adapter driver engine tests for host_driver.py.

All tests run inside per-test isolated TMPDIR roots with patch.dict(os.environ)
(never real HOME), using synthetic profile names and no per-profile env pins.
"""

from __future__ import annotations

import ast
import asyncio
from contextlib import contextmanager
import importlib
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import stat
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch


REPO_ROOT = Path(__file__).resolve().parents[2]
PKG_NAME = "hermes_kanban_manual_host_driver"
BASE_TS = 1_700_600_000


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


def _import_mod(name: str):
    _load_package()
    return importlib.import_module(f"{PKG_NAME}.{name}")


def _clear_host_caches() -> None:
    from gateway import session_context
    from hermes_cli import config as hconfig
    from hermes_cli import config_effective
    from hermes_cli import config_read_errors
    from hermes_cli import kanban_db
    from hermes_cli import plugins as hplugins
    from hermes_cli import profiles_run_elsewhere
    from hermes_constants import reset_hermes_home_key_cache

    hplugins._reset_plugin_managers_for_tests()
    hconfig._LOAD_CONFIG_CACHE.clear()
    hconfig._RAW_CONFIG_CACHE.clear()
    hconfig._LAST_EXPANDED_CONFIG_BY_PATH.clear()
    config_effective._EFFECTIVE_CACHE.clear()
    config_effective._LAST_GOOD_USER_RAW.clear()
    config_effective._RAW_RECOVERED.clear()
    config_read_errors._CONFIG_PARSE_WARNED.clear()
    config_read_errors._CONFIG_PARSE_FAILURES.clear()
    profiles_run_elsewhere._HOME_ANSWERS.clear()
    kanban_db._INITIALIZED_PATHS.clear()
    session_context.reset_session_vars()
    reset_hermes_home_key_cache()


class _FakePluginContext:
    """Minimal host-compatible PluginContext backed by real hermes_constants active profile."""

    def __init__(
        self,
        *,
        owner_profile: str,
        served_profiles: list[str],
        policy_data: dict | None = None,
        role: str = "gateway",
    ) -> None:
        self._owner_profile = owner_profile
        self._served_profiles = list(served_profiles)
        self._policy_data = policy_data
        self._role = role
        self.get_config_calls: list[str] = []

    @property
    def profile_name(self) -> str:
        from hermes_cli.profiles import get_active_profile_name

        return get_active_profile_name()

    def sdk_profiles(self) -> tuple[list[str], str]:
        return (list(self._served_profiles), self._owner_profile)

    def process_role(self) -> str:
        return self._role

    def get_config(self, key: str, default=None):
        self.get_config_calls.append(key)
        if key == "policy":
            return self._policy_data
        return default


class _FakeAdapter:
    """Minimal fake platform adapter exposing is_connected."""

    def __init__(self, *, connected: bool = True) -> None:
        self.is_connected = connected


class _FakeHostRegisterContext(_FakePluginContext):
    """Fake PluginContext supporting tool, platform handler, spawn_task, and on_unload registration."""

    def __init__(
        self,
        *,
        owner_profile: str,
        served_profiles: list[str],
        policy_data: dict | None = None,
        role: str = "gateway",
    ) -> None:
        super().__init__(
            owner_profile=owner_profile,
            served_profiles=served_profiles,
            policy_data=policy_data,
            role=role,
        )
        self.tools: dict[str, dict] = {}
        self.platform_handlers: list[tuple[str, object]] = []
        self.unload_callbacks: list[object] = []
        self.spawned_tasks: list[tuple[str | None, asyncio.Task]] = []

    def register_tool(self, **kwargs) -> None:
        self.tools[str(kwargs["name"])] = dict(kwargs)

    def register_platform_handler(self, platform: str, factory) -> None:
        self.platform_handlers.append((platform, factory))

    def on_unload(self, callback) -> None:
        self.unload_callbacks.append(callback)

    def spawn_task(self, coro, *, name: str | None = None) -> asyncio.Task:
        loop = asyncio.get_running_loop()
        task = loop.create_task(coro, name=name)
        self.spawned_tasks.append((name, task))
        return task


class HostDriverTests(unittest.TestCase):
    """host_driver.py tests in isolated TMPDIR fixture roots."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(dir=_temp_base_dir(), prefix="hostdrv_")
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
            "HERMES_KANBAN_DISPATCH_IN_GATEWAY",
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

    @contextmanager
    def _enter_profile(self, name: str):
        from hermes_constants import reset_hermes_home_override, set_hermes_home_override

        pdir = self._profile_dir(name)
        token = set_hermes_home_override(pdir)
        try:
            yield pdir
        finally:
            reset_hermes_home_override(token)

    def _profile_dir(self, name: str) -> Path:
        if name == "default":
            return self._hermes_home
        return self._hermes_home / "profiles" / name

    def _write_config(self, profile: str, text: str) -> Path:
        pdir = self._profile_dir(profile)
        pdir.mkdir(parents=True, exist_ok=True, mode=0o700)
        cfg = pdir / "config.yaml"
        cfg.write_text(text, encoding="utf-8")
        return cfg

    def _create_profile(
        self,
        name: str,
        *,
        dispatch_profiles: list[str] | None = None,
        orchestrator_profile: str | None = None,
        overrides_yaml: str = "",
    ) -> Path:
        lines = [
            "plugins:",
            "  isolation: in_process",
        ]
        if overrides_yaml:
            lines.append("  entries:")
            lines.append("    hermes-kanban-manual:")
            lines.append("      settings:")
            lines.append("        boards:")
            for oline in overrides_yaml.strip().splitlines():
                lines.append("          " + oline)
        lines.append("kanban:")
        lines.append("  dispatch_in_gateway: false")
        lines.append("  reconcile_orphans: false")
        if orchestrator_profile is not None:
            lines.append(f'  orchestrator_profile: "{orchestrator_profile}"')
        if dispatch_profiles is not None:
            lines.append("  dispatch_profiles:")
            for prof in dispatch_profiles:
                lines.append(f"    - {prof}")
        return self._write_config(name, "\n".join(lines) + "\n")

    def _write_gateway_state(self, served_profiles: list[str]) -> Path:
        state_path = self._hermes_home / "gateway_state.json"
        payload = {
            "gateway_state": "running",
            "served_profiles": list(served_profiles),
        }
        state_path.write_text(json.dumps(payload), encoding="utf-8")
        return state_path

    def _create_board(self, slug: str) -> Path:
        from hermes_cli import kanban_db
        from hermes_cli import kanban_db_boards

        kanban_db_boards.create_board(slug, name=f"Board {slug}")
        return kanban_db.board_dir(slug)

    def _insert_running_card(
        self,
        slug: str,
        *,
        task_id: str,
        assignee: str,
        tenant: str | None,
        run_id: int = 1,
        started_at: int = BASE_TS,
    ) -> None:
        from hermes_cli import kanban_db

        db_path = kanban_db.kanban_db_path(slug)
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute(
                """
                INSERT INTO tasks (
                    id, title, status, assignee, tenant, current_run_id,
                    claim_lock, worker_pid, scheduled_until, goal_mode,
                    workflow_template_id, created_at, started_at
                ) VALUES (?, ?, 'running', ?, ?, ?, ?, NULL, NULL, 0, NULL, ?, ?)
                """,
                (
                    task_id,
                    f"Task {task_id}",
                    assignee,
                    tenant,
                    run_id,
                    f"manual:{assignee}",
                    started_at,
                    started_at,
                ),
            )
            conn.execute(
                """
                INSERT INTO task_runs (
                    id, task_id, status, profile, claim_lock,
                    started_at, ended_at, outcome, worker_pid
                ) VALUES (?, ?, 'running', ?, ?, ?, NULL, NULL, NULL)
                """,
                (
                    run_id,
                    task_id,
                    assignee,
                    f"manual:{assignee}",
                    started_at,
                ),
            )
            conn.commit()
        finally:
            conn.close()

    def _insert_non_running_card(
        self,
        slug: str,
        *,
        task_id: str,
        assignee: str,
        tenant: str | None,
        status: str = "ready",
        created_at: int = BASE_TS,
    ) -> None:
        from hermes_cli import kanban_db

        db_path = kanban_db.kanban_db_path(slug)
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute(
                """
                INSERT INTO tasks (
                    id, title, status, assignee, tenant, current_run_id,
                    claim_lock, worker_pid, scheduled_until, goal_mode,
                    workflow_template_id, created_at
                ) VALUES (?, ?, ?, ?, ?, NULL, NULL, NULL, NULL, 0, NULL, ?)
                """,
                (
                    task_id,
                    f"Task {task_id}",
                    status,
                    assignee,
                    tenant,
                    created_at,
                ),
            )
            conn.commit()
        finally:
            conn.close()

    def _capture_scope(
        self,
        owner: str,
        served: list[str],
        policy_data: dict | None = None,
    ):
        hp = _import_mod("host_policy")
        ctx = _FakePluginContext(
            owner_profile=owner,
            served_profiles=served,
            policy_data=policy_data,
        )
        with self._enter_profile(owner):
            scope = hp.PluginScope.capture_at_register(ctx)
        self.assertEqual(scope.owner, owner)
        return ctx, scope

    def _make_policy(
        self,
        owner: str,
        boards: list[tuple[str, str | None]],
    ):
        hp = _import_mod("host_policy")
        return hp.HostPolicy(
            version=hp.POLICY_VERSION,
            owner=owner,
            boards=tuple(
                hp.BoardPolicy(
                    board=b,
                    tenant=t,
                    activity_tools=True if t is not None else False,
                )
                for b, t in boards
            ),
            self_delivery=hp.SelfDeliveryConfig(
                origin={"platform": "syn", "chat_id": f"chat-{owner}"},
                platform="syn",
                chat_id=f"chat-{owner}",
                profile=None,
            ),
        )

    @staticmethod
    def _ok_route_resolver(
        expected_assignee: str,
        board_identity: str,
        tenant: str | None,
        task_id: str,
        run_id: int,
    ):
        wd = _import_mod("watchdog")
        return wd.VerifiedAssigneeRoute(
            assignee_id=expected_assignee,
            route_id=f"route:{expected_assignee}",
            channel="syn",
            authority_verified=True,
        )

    # ── Detector 1 ──────────────────────────────────────────────────────────

    def test_tick_rechecks_scope_before_any_config_read(self) -> None:
        """Detector 1: scope_ok (2) false -> zero config/policy/resolver reads, no runner.lock open."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        hb = _import_mod("host_board")

        served = ["default", "syn-orch", "syn-other"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._create_profile("syn-other")
        self._write_gateway_state(served)
        bdir = self._create_board("board-alpha")

        ctx, scope = self._capture_scope("syn-orch", served)
        policy = self._make_policy("syn-orch", [("board-alpha", "t-alpha")])

        policy_loader_calls = 0
        resolver_calls = 0
        list_boards_calls = 0
        lock_calls = 0

        def _spy_policy_loader():
            nonlocal policy_loader_calls
            policy_loader_calls += 1
            return hp.PolicyLoadResult(ok=True, policy=policy, code="ok", reason="ok")

        class _SpyResolver:
            def resolve(self, slug, board_snapshot=None):
                nonlocal resolver_calls
                resolver_calls += 1
                return hp.OrchestratorResolution("mapped", "syn-orch", "base", "ok", None)

        def _spy_list_boards(names):
            nonlocal list_boards_calls
            list_boards_calls += 1
            return hb.list_approved_boards(names)

        def _spy_lock(*args, **kwargs):
            nonlocal lock_calls
            lock_calls += 1
            return hb.acquire_board_runner_lock(*args, **kwargs)

        engine = hd.HostDriverEngine(
            scope=scope,
            policy_loader=_spy_policy_loader,
            orchestrator_resolver=_SpyResolver(),
            clock=lambda: BASE_TS + 1200,
            list_boards=_spy_list_boards,
            acquire_runner_lock=_spy_lock,
        )
        self.addCleanup(engine.shutdown)

        # Enter a different profile so ambient != owner (scope_ok check 2 is false).
        with self._enter_profile("syn-other"):
            with (
                patch("hermes_cli.config.load_config_readonly", side_effect=AssertionError("must not read config")),
                patch("hermes_cli.config_effective.load_root_config", side_effect=AssertionError("must not read root config")),
            ):
                res = engine.run_boards()

        self.assertFalse(res["ok"])
        self.assertEqual(res["reason"], "scope_ambient_mismatch")
        self.assertEqual(res["boards"], {})
        self.assertEqual(ctx.get_config_calls, [])
        self.assertEqual(policy_loader_calls, 0)
        self.assertEqual(resolver_calls, 0)
        self.assertEqual(list_boards_calls, 0)
        self.assertEqual(lock_calls, 0)
        self.assertFalse((bdir / "hermes-kanban-manual" / "runner.lock").exists())

    # ── Detector 2 ──────────────────────────────────────────────────────────

    def test_non_orchestrator_instance_never_opens_runner_lock(self) -> None:
        """Detector 2: resolver != owner -> skipped with resolver reason or not_orchestrator, runner.lock never opened."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        hb = _import_mod("host_board")

        served = ["default", "syn-orch", "syn-other"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._create_profile("syn-other")
        self._write_gateway_state(served)
        bdir = self._create_board("board-alpha")

        _, scope = self._capture_scope("syn-other", served)
        policy = self._make_policy("syn-other", [("board-alpha", "t-alpha")])

        lock_calls = 0

        def _spy_lock(*args, **kwargs):
            nonlocal lock_calls
            lock_calls += 1
            return hb.acquire_board_runner_lock(*args, **kwargs)

        # Case 1: mapped to a different orchestrator -> not_orchestrator.
        engine = hd.HostDriverEngine(
            scope=scope,
            policy=policy,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=lambda: BASE_TS + 1200,
            acquire_runner_lock=_spy_lock,
        )
        self.addCleanup(engine.shutdown)

        with self._enter_profile("syn-other"):
            res = engine.run_boards()

        self.assertTrue(res["ok"])
        self.assertIn("board-alpha", res["boards"])
        self.assertEqual(res["boards"]["board-alpha"]["reason"], "not_orchestrator")
        self.assertEqual(lock_calls, 0)
        self.assertFalse((bdir / "hermes-kanban-manual" / "runner.lock").exists())

        # Case 2: resolver refuses (base unset) -> resolver reason recorded, lock still never opened.
        self._create_profile("default", orchestrator_profile="")
        with self._enter_profile("syn-other"):
            res2 = engine.run_boards()

        self.assertEqual(res2["boards"]["board-alpha"]["reason"], "orchestrator_base_unset")
        self.assertEqual(lock_calls, 0)
        self.assertFalse((bdir / "hermes-kanban-manual" / "runner.lock").exists())

    # ── Detector 3 ──────────────────────────────────────────────────────────

    def test_two_instances_one_process_single_holder(self) -> None:
        """Detector 3: two same-owner instances in one process -> holder dispatches due H1 once, other gets runner_contended, opens activity-only unheld H1 without acquire_scanner or second dispatch."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        hs = _import_mod("host_store")
        ho = _import_mod("handoff")
        wd = _import_mod("watchdog")
        el = _import_mod("episode_ledger")

        served = ["default", "syn-orch", "syn-assignee"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch", dispatch_profiles=["syn-assignee"])
        self._create_profile("syn-assignee")
        self._write_gateway_state(served)
        bdir = self._create_board("board-alpha")
        self._insert_running_card(
            "board-alpha",
            task_id="t_a3000001",
            assignee="syn-assignee",
            tenant="t-alpha",
            run_id=1,
            started_at=BASE_TS,
        )
        with hs.open_board_store(
            "board-alpha",
            open_ledger=False,
            open_activity=True,
            open_receiver=False,
        ) as bs_seed:
            assert bs_seed.activity_store is not None
            bs_seed.activity_store.sync_task_state(
                "board-alpha",
                "t-alpha",
                "t_a3000001",
                1,
                "syn-assignee",
                "running",
                "manual:syn-assignee",
                None,
            )
            seed_clock = ho.SyntheticClock(BASE_TS + 100)
            seed_svc = ho.OfflineHandoffService(bs_seed.activity_store, seed_clock)
            assignee_ctx = ho.PrincipalContext(
                principal_id="syn-assignee",
                scope=ho.Scope("board-alpha", "t-alpha", "t_a3000001", 1),
                persona_id=None,
            )
            seeded_h1 = seed_svc._create_handoff_immediate_route_unavailable(
                assignee_ctx,
                {
                    "request_id": "req-det3-due-h1",
                    "recipient_id": "syn-orch",
                    "report_kind": "decision",
                    "summary": "due handoff for same-owner holder contention check",
                    "completed": "step 1",
                    "remaining": "step 2",
                    "next_action": "ack",
                },
            )
            # Keep card healthy within stale threshold at BASE_TS + 1200 so only H1 reminder is due.
            seed_clock.advance(1000)
            seed_svc.record_progress(assignee_ctx, evidence="det3 recent progress")
        hid = seeded_h1.handoff_id

        _, scope1 = self._capture_scope("syn-orch", served)
        _, scope2 = self._capture_scope("syn-orch", served)
        policy = self._make_policy("syn-orch", [("board-alpha", "t-alpha")])

        store_open_calls_2: list[tuple[tuple[object, ...], dict[str, object]]] = []
        opened_store_shapes_2: list[tuple[bool, bool, bool, bool]] = []
        dispatched_1: list[object] = []
        dispatched_2: list[object] = []

        def _spy_open_store_2(*args, **kwargs):
            store_open_calls_2.append((args, dict(kwargs)))
            bs = hs.open_board_store(*args, **kwargs)
            try:
                opened_store_shapes_2.append(
                    (
                        bs.ledger_conn is not None,
                        bs.ledger is not None,
                        bs.activity_store is not None,
                        bs.receiver_conn is not None,
                    )
                )
            except BaseException:
                bs.close()
                raise
            return bs

        eng1 = hd.HostDriverEngine(
            scope=scope1,
            policy=policy,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=lambda: BASE_TS + 1200,
            route_resolver=self._ok_route_resolver,
            delivery_sink=lambda req: (
                dispatched_1.append(req),
                wd.DeliveryOutcome(
                    status="accepted",
                    receipt_id=f"rcpt-1-{len(dispatched_1)}",
                    send_nonce=req.send_nonce,
                    live_receipt=True,
                ),
            )[1],
        )
        eng2 = hd.HostDriverEngine(
            scope=scope2,
            policy=policy,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=lambda: BASE_TS + 1200,
            open_board_store=_spy_open_store_2,
            route_resolver=self._ok_route_resolver,
            delivery_sink=lambda req: (
                dispatched_2.append(req),
                wd.DeliveryOutcome(
                    status="accepted",
                    receipt_id="rcpt-unexpected-2",
                    send_nonce=req.send_nonce,
                    live_receipt=True,
                ),
            )[1],
        )
        self.addCleanup(eng1.shutdown)
        self.addCleanup(eng2.shutdown)

        with self._enter_profile("syn-orch"):
            r1 = eng1.run_boards()
            with patch.object(
                el.EpisodeLedger,
                "acquire_scanner",
                wraps=el.EpisodeLedger.acquire_scanner,
            ) as spy_acquire_2:
                r2 = eng2.run_boards()

        b1 = r1["boards"]["board-alpha"]
        self.assertTrue(b1["ok"], r1)
        self.assertIn("board-alpha", eng1.held_boards)
        self.assertEqual(len(b1["scan"]["admitted"]), 1, b1)
        self.assertEqual(b1["scan"]["admitted"][0]["handoff_id"], hid)
        self.assertEqual(len(dispatched_1), 1)
        self.assertEqual(dispatched_1[0].kind, "h1_reminder")
        self.assertEqual(dispatched_1[0].handoff_id, hid)
        self.assertEqual(dispatched_1[0].recipient_id, "syn-orch")
        self.assertEqual(dispatched_1[0].attempt_number, 2)

        # runner.json permissions asserted only as owner-only.
        runner_json = bdir / "hermes-kanban-manual" / "runner.json"
        self.assertTrue(runner_json.exists())
        st = os.lstat(runner_json)
        self.assertEqual(st.st_mode & 0o077, 0)

        # Second instance gets runner_contended, stays non-holder, and opens ONLY the
        # activity-only store for legitimate unheld H1 (no ledger/scanner lease or duplicate dispatch).
        b2 = r2["boards"]["board-alpha"]
        self.assertEqual(b2["reason"], "runner_contended")
        self.assertIs(b2["held"], False)
        self.assertNotIn("board-alpha", eng2.held_boards)
        self.assertEqual(
            store_open_calls_2,
            [
                (
                    ("board-alpha",),
                    {
                        "open_ledger": False,
                        "open_activity": True,
                        "open_receiver": False,
                    },
                )
            ],
        )
        self.assertEqual(opened_store_shapes_2, [(False, False, True, False)])
        self.assertEqual(spy_acquire_2.call_count, 0)
        self.assertTrue(b2["h1_scan"]["ok"] and b2["h1_scan"]["scanned"], b2)
        self.assertEqual(b2["h1_scan"]["admitted"], [])
        self.assertEqual(b2["h1_scan"]["decisions"][hid]["reason"], "cooldown")
        self.assertEqual(dispatched_2, [])

        # Durable attempt count confirms only immediate #1 (failed) + holder reminder #2 (delivered_unacked).
        with hs.open_board_store(
            "board-alpha",
            open_ledger=False,
            open_activity=True,
            open_receiver=False,
        ) as bs_check:
            assert bs_check.activity_store is not None
            atts = bs_check.activity_store.list_attempts(hid)
        self.assertEqual(len(atts), 2, atts)
        self.assertEqual([a.attempt_number for a in atts], [1, 2])
        self.assertEqual([a.status for a in atts], ["failed", "delivered_unacked"])

    # ── Detector 4 ──────────────────────────────────────────────────────────

    def test_inprocess_reload_waits_for_drain_without_replay(self) -> None:
        """Detector 4: in-process reload drain without replay + fencing-breach defence-in-depth case."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        ho = _import_mod("handoff")
        wd = _import_mod("watchdog")
        el = _import_mod("episode_ledger")

        # ── Part A: Normal in-process reload ──
        with self.subTest(case="normal_inprocess_reload"):
            served = ["default", "syn-orch", "syn-assignee"]
            self._create_profile("default", orchestrator_profile="syn-orch")
            self._create_profile("syn-orch")
            self._create_profile("syn-assignee")
            self._write_gateway_state(served)
            self._create_board("board-reload")
            self._insert_running_card(
                "board-reload",
                task_id="t_aa000001",
                assignee="syn-assignee",
                tenant="t-reload",
                run_id=1,
                started_at=BASE_TS,
            )
            self._insert_running_card(
                "board-reload",
                task_id="t_aa000002",
                assignee="syn-assignee",
                tenant="t-reload",
                run_id=2,
                started_at=BASE_TS,
            )

            clock = ho.SyntheticClock(BASE_TS + 1200)
            in_delivery = threading.Event()
            release_delivery = threading.Event()
            injects_a: list[str] = []
            injects_b: list[str] = []

            def _sink_a(req):
                injects_a.append(req.task_id)
                if req.task_id == "t_aa000001":
                    in_delivery.set()
                    release_delivery.wait(timeout=120.0)
                return wd.DeliveryOutcome(
                    status="accepted",
                    receipt_id=f"rcpt-a-{req.task_id}",
                    send_nonce=req.send_nonce,
                )

            def _sink_b(req):
                injects_b.append(req.task_id)
                return wd.DeliveryOutcome(
                    status="accepted",
                    receipt_id=f"rcpt-b-{req.task_id}",
                    send_nonce=req.send_nonce,
                )

            _, scope_a = self._capture_scope("syn-orch", served)
            _, scope_b = self._capture_scope("syn-orch", served)
            policy = self._make_policy("syn-orch", [("board-reload", "t-reload")])

            eng_a = hd.HostDriverEngine(
                scope=scope_a,
                policy=policy,
                orchestrator_resolver=hp.build_root_orchestrator_resolver(),
                clock=clock.now,
                route_resolver=self._ok_route_resolver,
                delivery_sink=_sink_a,
            )
            eng_b = hd.HostDriverEngine(
                scope=scope_b,
                policy=policy,
                orchestrator_resolver=hp.build_root_orchestrator_resolver(),
                clock=clock.now,
                route_resolver=self._ok_route_resolver,
                delivery_sink=_sink_b,
            )
            self.addCleanup(eng_a.shutdown)
            self.addCleanup(eng_b.shutdown)

            res_a_box: list[dict] = []

            def _run_a():
                with self._enter_profile("syn-orch"):
                    res_a_box.append(eng_a.run_boards())

            t_a = threading.Thread(target=_run_a)
            t_a.start()
            self.assertTrue(in_delivery.wait(timeout=120.0))

            # Successor gets runner_contended while A is in flight.
            with self._enter_profile("syn-orch"):
                rb1 = eng_b.run_boards()
            self.assertEqual(rb1["boards"]["board-reload"]["reason"], "runner_contended")

            # Non-blocking shutdown on A defers while in flight; lock remains held.
            shut_deferred = eng_a.shutdown(now_ts=clock.now(), blocking=False)
            self.assertTrue(shut_deferred["deferred"])
            self.assertIn("board-reload", eng_a.held_boards)

            with self._enter_profile("syn-orch"):
                rb2 = eng_b.run_boards()
            self.assertEqual(rb2["boards"]["board-reload"]["reason"], "runner_contended")

            # Unblock A -> finishes Card 1, takes NO reservation for Card 2 after _stopped.
            release_delivery.set()
            t_a.join(timeout=120.0)
            self.assertFalse(t_a.is_alive())
            self.assertEqual(len(res_a_box), 1)
            self.assertNotEqual(res_a_box[0]["boards"]["board-reload"].get("code"), "ledger_error")
            self.assertEqual(injects_a, ["t_aa000001"])  # Card 2 not reserved after _stopped

            # Finalize drain -> releases lock and closes connections.
            shut_done = eng_a.shutdown(now_ts=clock.now(), blocking=False)
            self.assertFalse(shut_done["deferred"])
            self.assertNotIn("board-reload", eng_a.held_boards)

            # Successor now acquires generation+1 cleanly; Card 1 NOT replayed, Card 2 delivered once.
            with self._enter_profile("syn-orch"):
                rb3 = eng_b.run_boards()
            self.assertTrue(rb3["boards"]["board-reload"]["ok"], rb3)
            self.assertNotEqual(rb3["boards"]["board-reload"].get("code"), "ledger_error")
            self.assertEqual(rb3["boards"]["board-reload"]["scan"]["scanner_generation"], 2)
            self.assertEqual(injects_a.count("t_aa000001") + injects_b.count("t_aa000001"), 1)
            self.assertEqual(injects_b, ["t_aa000002"])

            eng_b.shutdown(now_ts=clock.now())

        # ── Part B: Fencing-breach defence-in-depth case ──
        with self.subTest(case="e_s5b2_1_fencing_breach_defence_in_depth"):
            served = ["default", "syn-orch", "syn-assignee"]
            self._create_profile("default", orchestrator_profile="syn-orch")
            self._create_profile("syn-orch")
            self._create_profile("syn-assignee")
            self._write_gateway_state(served)
            bdir = self._create_board("board-fence")
            self._insert_running_card(
                "board-fence",
                task_id="t_bb000001",
                assignee="syn-assignee",
                tenant="t-fence",
                run_id=1,
                started_at=BASE_TS,
            )

            clock_f = ho.SyntheticClock(BASE_TS + 1200)
            in_send_f = threading.Event()
            release_send_f = threading.Event()

            def _sink_f(req):
                in_send_f.set()
                release_send_f.wait(timeout=120.0)
                return wd.DeliveryOutcome(
                    status="accepted",
                    receipt_id="rcpt-late",
                    send_nonce=req.send_nonce,
                )

            _, scope_f = self._capture_scope("syn-orch", served)
            policy_f = self._make_policy("syn-orch", [("board-fence", "t-fence")])
            eng_a_f = hd.HostDriverEngine(
                scope=scope_f,
                policy=policy_f,
                orchestrator_resolver=hp.build_root_orchestrator_resolver(),
                clock=clock_f.now,
                route_resolver=self._ok_route_resolver,
                delivery_sink=_sink_f,
            )
            self.addCleanup(eng_a_f.shutdown)

            # Step 1: A holds g=1 with a scan in flight.
            box_f: list[dict] = []

            def _run_af():
                with self._enter_profile("syn-orch"):
                    box_f.append(eng_a_f.run_boards())

            t_af = threading.Thread(target=_run_af)
            t_af.start()
            self.assertTrue(in_send_f.wait(timeout=120.0))

            # Step 2: Clock passes A's expiry (default 300s).
            clock_f.advance(310)

            # Step 3: Foreign scanner B (public APIs only on second ledger connection)
            # gets quiesce_and_reconcile_required, auto-reconciles, and acquires g+1.
            ledger_path = bdir / "hermes-kanban-manual" / "ledger.db"
            conn_b = sqlite3.connect(str(ledger_path))
            self.addCleanup(conn_b.close)
            ledger_b = el.EpisodeLedger(conn_b, initialize=False)
            shard_id = "kmw:board-fence"
            scanner_b = "syn-foreign:b1"

            acq_b1 = ledger_b.acquire_scanner(shard_id, scanner_b, now_ts=clock_f.now())
            self.assertFalse(acq_b1.acquired)
            self.assertEqual(acq_b1.reason, "quiesce_and_reconcile_required")

            rec_b = ledger_b.reconcile_shard(shard_id, now_ts=clock_f.now())
            self.assertTrue(rec_b.quiesced)

            acq_b2 = ledger_b.acquire_scanner(shard_id, scanner_b, now_ts=clock_f.now())
            self.assertTrue(acq_b2.acquired)
            self.assertIsNotNone(acq_b2.lease)
            self.assertEqual(acq_b2.lease.generation, 2)

            # Step 4: Clock passes B's expiry as well.
            clock_f.advance(310)

            # Step 5: A drains late (requested while still in flight).
            self.assertTrue(eng_a_f.shutdown(blocking=False)["deferred"])
            release_send_f.set()
            t_af.join(timeout=120.0)
            self.assertFalse(t_af.is_alive())
            shut_late = eng_a_f.shutdown(now_ts=clock_f.now(), blocking=False)
            self.assertFalse(shut_late["deferred"])

            # Assert via public read_diagnostics: shard is active (not quiesced), scanner_id=B, generation=g+1.
            diag = el.read_diagnostics(conn_b, shard_id=shard_id)
            self.assertEqual(len(diag.shards), 1)
            shard_after = diag.shards[0]
            self.assertEqual(shard_after.state, "active")
            self.assertEqual(shard_after.scanner_id, scanner_b)
            self.assertEqual(shard_after.generation, 2)

    # ── Detector 5 ──────────────────────────────────────────────────────────

    def test_kill_mid_send_reconciles_unknown_after_lease_expiry(self) -> None:
        """Detector 5: dead holder simulated by releasing lock fd while lease remains -> shard_busy until expiry, then unknown/scanner_crash_orphaned_sending, no replay."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        hb = _import_mod("host_board")
        ho = _import_mod("handoff")
        wd = _import_mod("watchdog")
        el = _import_mod("episode_ledger")

        served = ["default", "syn-orch", "syn-assignee"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._create_profile("syn-assignee")
        self._write_gateway_state(served)
        bdir = self._create_board("board-kill")
        self._insert_running_card(
            "board-kill",
            task_id="t_cc000001",
            assignee="syn-assignee",
            tenant="t-kill",
            run_id=1,
            started_at=BASE_TS,
        )

        clock = ho.SyntheticClock(BASE_TS + 1200)
        in_send = threading.Event()
        release_a = threading.Event()
        captured_leases: list[hb.BoardRunnerLease] = []
        injects_b: list[str] = []

        def _lock_capture(*args, **kwargs):
            res = hb.acquire_board_runner_lock(*args, **kwargs)
            if res.acquired and res.lease is not None:
                captured_leases.append(res.lease)
            return res

        def _sink_a(req):
            in_send.set()
            release_a.wait(timeout=120.0)
            return wd.DeliveryOutcome(status="unknown", reason="dead_holder_late")

        def _sink_b(req):
            injects_b.append(req.task_id)
            return wd.DeliveryOutcome(
                status="accepted",
                receipt_id="should-not-replay",
                send_nonce=req.send_nonce,
            )

        _, scope_a = self._capture_scope("syn-orch", served)
        _, scope_b = self._capture_scope("syn-orch", served)
        policy = self._make_policy("syn-orch", [("board-kill", "t-kill")])

        eng_a = hd.HostDriverEngine(
            scope=scope_a,
            policy=policy,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=clock.now,
            acquire_runner_lock=_lock_capture,
            route_resolver=self._ok_route_resolver,
            delivery_sink=_sink_a,
        )
        eng_b = hd.HostDriverEngine(
            scope=scope_b,
            policy=policy,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=clock.now,
            route_resolver=self._ok_route_resolver,
            delivery_sink=_sink_b,
        )
        self.addCleanup(eng_b.shutdown)
        self.addCleanup(eng_a.shutdown)

        t_a = threading.Thread(target=lambda: self._run_under_profile(eng_a, "syn-orch"))
        t_a.start()
        self.assertTrue(in_send.wait(timeout=120.0))

        # Simulate dead holder: release runner.lock fd while active lease remains (no process kill).
        self.assertEqual(len(captured_leases), 1)
        captured_leases[0].release()

        # Before lease expiry: successor acquires lock but gets shard_busy, zero injects.
        clock.advance(100)
        with self._enter_profile("syn-orch"):
            rb_busy = eng_b.run_boards()
        self.assertEqual(rb_busy["boards"]["board-kill"]["scan"]["skipped_reason"], "shard_busy")
        self.assertEqual(injects_b, [])

        # After lease expiry: successor auto-reconciles to unknown/scanner_crash_orphaned_sending, no replay.
        clock.advance(210)
        with self._enter_profile("syn-orch"):
            rb_rec = eng_b.run_boards()
        self.assertTrue(rb_rec["boards"]["board-kill"]["ok"], rb_rec)
        self.assertTrue(rb_rec["boards"]["board-kill"]["scan"]["scanned"])
        self.assertEqual(injects_b, [])

        ledger_path = bdir / "hermes-kanban-manual" / "ledger.db"
        conn_chk = sqlite3.connect(str(ledger_path))
        self.addCleanup(conn_chk.close)
        diag = el.read_diagnostics(conn_chk, shard_id="kmw:board-kill")
        self.assertEqual(len(diag.all_unresolved), 1)
        ep = diag.all_unresolved[0]
        self.assertEqual(ep.state, "unknown")
        self.assertEqual(ep.reason, "scanner_crash_orphaned_sending")

        # Clean teardown of paused thread A.
        release_a.set()
        t_a.join(timeout=120.0)
        self.assertFalse(t_a.is_alive())

    def _run_under_profile(self, engine, profile: str):
        with self._enter_profile(profile):
            return engine.run_boards()

    # ── Detector 6 ──────────────────────────────────────────────────────────

    def test_orchestrator_change_hands_over_without_replay(self) -> None:
        """Detector 6: edit isolated root config.yaml between ticks without reload -> handover X -> Y without replay."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        ho = _import_mod("handoff")
        wd = _import_mod("watchdog")

        served = ["default", "syn-orch-x", "syn-orch-y", "syn-assignee"]
        self._create_profile("default", orchestrator_profile="syn-orch-x")
        self._create_profile("syn-orch-x")
        self._create_profile("syn-orch-y")
        self._create_profile("syn-assignee")
        self._write_gateway_state(served)
        self._create_board("board-handover")
        self._insert_running_card(
            "board-handover",
            task_id="t_dd000001",
            assignee="syn-assignee",
            tenant="t-ho",
            run_id=1,
            started_at=BASE_TS,
        )

        clock = ho.SyntheticClock(BASE_TS + 1200)
        injects_x: list[str] = []
        injects_y: list[str] = []

        def _sink_x(req):
            injects_x.append(req.task_id)
            return wd.DeliveryOutcome(
                status="accepted",
                receipt_id=f"rcpt-x-{req.task_id}",
                send_nonce=req.send_nonce,
            )

        def _sink_y(req):
            injects_y.append(req.task_id)
            return wd.DeliveryOutcome(
                status="accepted",
                receipt_id=f"rcpt-y-{req.task_id}",
                send_nonce=req.send_nonce,
            )

        _, scope_x = self._capture_scope("syn-orch-x", served)
        _, scope_y = self._capture_scope("syn-orch-y", served)
        policy_x = self._make_policy("syn-orch-x", [("board-handover", "t-ho")])
        policy_y = self._make_policy("syn-orch-y", [("board-handover", "t-ho")])

        eng_x = hd.HostDriverEngine(
            scope=scope_x,
            policy=policy_x,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=clock.now,
            route_resolver=self._ok_route_resolver,
            delivery_sink=_sink_x,
        )
        eng_y = hd.HostDriverEngine(
            scope=scope_y,
            policy=policy_y,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=clock.now,
            route_resolver=self._ok_route_resolver,
            delivery_sink=_sink_y,
        )
        self.addCleanup(eng_x.shutdown)
        self.addCleanup(eng_y.shutdown)

        # Tick 1: X holds board and delivers 1 check for t_dd000001; Y skips.
        with self._enter_profile("syn-orch-x"):
            rx1 = eng_x.run_boards()
        with self._enter_profile("syn-orch-y"):
            ry1 = eng_y.run_boards()

        self.assertTrue(rx1["boards"]["board-handover"]["ok"], rx1)
        self.assertEqual(injects_x, ["t_dd000001"])
        self.assertEqual(ry1["boards"]["board-handover"]["reason"], "not_orchestrator")
        self.assertEqual(injects_y, [])

        # Edit isolated root config.yaml between ticks (no plugin reload, no cache clear):
        # change base orchestrator from syn-orch-x to syn-orch-y, and add a new due card t_dd000002.
        self._create_profile("default", orchestrator_profile="syn-orch-y")
        self._insert_running_card(
            "board-handover",
            task_id="t_dd000002",
            assignee="syn-assignee",
            tenant="t-ho",
            run_id=2,
            started_at=BASE_TS,
        )
        clock.advance(600)

        # Tick 2: X sees orchestrator changed -> hands over without injecting; zero ledger_error.
        with self._enter_profile("syn-orch-x"):
            rx2 = eng_x.run_boards()
        self.assertNotIn("board-handover", eng_x.held_boards)
        self.assertNotEqual(rx2["boards"]["board-handover"].get("code"), "ledger_error")
        self.assertEqual(injects_x, ["t_dd000001"])  # zero to X after change

        # Tick 3: Y takes over, does NOT replay t_dd000001, delivers due check for t_dd000002 to Y only.
        with self._enter_profile("syn-orch-y"):
            ry2 = eng_y.run_boards()
        self.assertTrue(ry2["boards"]["board-handover"]["ok"], ry2)
        self.assertNotEqual(ry2["boards"]["board-handover"].get("code"), "ledger_error")
        self.assertIn("board-handover", eng_y.held_boards)
        self.assertEqual(injects_x, ["t_dd000001"])
        self.assertEqual(injects_y, ["t_dd000002"])

    # ── Detector 7 ──────────────────────────────────────────────────────────

    def test_host_h1_runtime_resolve_principal_is_card_scoped(self) -> None:
        """Detector 7: two cards with different assignees get distinct card-scoped runtimes; third gate-failing card gets none + h1_scan_unauthorized."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        ho = _import_mod("handoff")
        wd = _import_mod("watchdog")

        served = ["default", "syn-orch", "syn-assignee-a", "syn-assignee-b", "syn-blocked"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch", dispatch_profiles=["syn-assignee-a", "syn-assignee-b"])
        self._create_profile("syn-assignee-a")
        self._create_profile("syn-assignee-b")
        self._create_profile("syn-blocked")
        self._write_gateway_state(served)
        self._create_board("board-h1rt")
        self._insert_running_card(
            "board-h1rt",
            task_id="t_ee000001",
            assignee="syn-assignee-a",
            tenant="t-h1rt",
            run_id=11,
            started_at=BASE_TS,
        )
        self._insert_running_card(
            "board-h1rt",
            task_id="t_ee000002",
            assignee="syn-assignee-b",
            tenant="t-h1rt",
            run_id=22,
            started_at=BASE_TS,
        )
        self._insert_running_card(
            "board-h1rt",
            task_id="t_ee000003",
            assignee="syn-blocked",
            tenant="t-h1rt",
            run_id=33,
            started_at=BASE_TS,
        )

        captured_runtimes: list[tuple[wd.OfflineH1Runtime, ...]] = []

        class _SpyCoordinator(wd.H1Coordinator):
            def scan_once(self, *, respect_cadence: bool = True):
                if self._scan_runtime is not None:
                    rts = self._scan_runtime.read_h1_runtimes()
                    if rts is not None:
                        captured_runtimes.append(rts)
                return super().scan_once(respect_cadence=respect_cadence)

        _, scope = self._capture_scope("syn-orch", served)
        policy = self._make_policy("syn-orch", [("board-h1rt", "t-h1rt")])

        eng = hd.HostDriverEngine(
            scope=scope,
            policy=policy,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=lambda: BASE_TS + 100,
            coordinator_factory=_SpyCoordinator,
        )
        self.addCleanup(eng.shutdown)

        with self._enter_profile("syn-orch"):
            res = eng.run_boards()

        b_res = res["boards"]["board-h1rt"]
        self.assertTrue(b_res["ok"], b_res)
        self.assertGreaterEqual(len(captured_runtimes), 1)
        rts = captured_runtimes[0]
        self.assertEqual(len(rts), 2)

        by_task = {rt.resolve_principal().scope.task_id: rt for rt in rts}
        self.assertEqual(set(by_task.keys()), {"t_ee000001", "t_ee000002"})

        expected_a = ho.PrincipalContext(
            principal_id="syn-assignee-a",
            scope=ho.Scope("board-h1rt", "t-h1rt", "t_ee000001", 11),
            persona_id=None,
        )
        expected_b = ho.PrincipalContext(
            principal_id="syn-assignee-b",
            scope=ho.Scope("board-h1rt", "t-h1rt", "t_ee000002", 22),
            persona_id=None,
        )
        p_a = by_task["t_ee000001"].resolve_principal()
        p_b = by_task["t_ee000002"].resolve_principal()
        self.assertEqual(p_a, expected_a)
        self.assertEqual(p_b, expected_b)
        self.assertFalse(hasattr(p_a, "grants"))
        self.assertFalse(hasattr(p_b, "grants"))
        self.assertNotEqual(p_a.principal_id, p_b.principal_id)

        # Gate-failing third card gets no runtime and records h1_scan_unauthorized.
        self.assertEqual(b_res["h1_card_reasons"].get("t_ee000003"), "h1_scan_unauthorized")

    # ── Detector 8 ──────────────────────────────────────────────────────────

    def test_held_slug_runs_scan_once_only_and_unheld_recipient_slug_runs_scan_h1_once_only(self) -> None:
        """Detector 8: held slug calls scan_once only; unheld recipient slug calls scan_h1_once only without lock/ledger/resolver."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        hb = _import_mod("host_board")
        hs = _import_mod("host_store")
        wd = _import_mod("watchdog")

        served = ["default", "syn-dual", "syn-other", "syn-assignee"]
        self._create_profile(
            "default",
            orchestrator_profile="syn-other",
            overrides_yaml='board-held:\n  orchestrator_profile: "syn-dual"\n',
        )
        self._create_profile("syn-dual")
        self._create_profile("syn-other")
        self._create_profile("syn-assignee")
        self._write_gateway_state(served)
        bdir_held = self._create_board("board-held")
        bdir_unheld = self._create_board("board-unheld")
        self._insert_running_card(
            "board-held",
            task_id="t_f1000001",
            assignee="syn-assignee",
            tenant="t-held",
            run_id=1,
            started_at=BASE_TS,
        )
        self._insert_running_card(
            "board-unheld",
            task_id="t_f1000002",
            assignee="syn-assignee",
            tenant="t-unheld",
            run_id=1,
            started_at=BASE_TS,
        )

        scan_once_slugs: list[str] = []
        scan_h1_once_slugs: list[str] = []
        h1_runtime_types: list[type] = []
        lock_slugs: list[str] = []
        store_open_log: list[tuple[str, bool, bool]] = []
        resolver_calls_during_h1: list[str] = []
        in_h1_substep = False

        base_resolver = hp.build_root_orchestrator_resolver()

        class _SpyResolver:
            def resolve(self, slug, board_snapshot=None):
                if in_h1_substep:
                    resolver_calls_during_h1.append(slug)
                return base_resolver.resolve(slug, board_snapshot=board_snapshot)

        def _spy_lock(slug, **kwargs):
            lock_slugs.append(slug)
            return hb.acquire_board_runner_lock(slug, **kwargs)

        def _spy_open_store(slug, **kwargs):
            store_open_log.append((slug, bool(kwargs.get("open_ledger", True)), bool(kwargs.get("open_activity", True))))
            return hs.open_board_store(slug, **kwargs)

        class _SpyCoordinator(wd.H1Coordinator):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self._slug_hint = (
                    self._scan_runtime.shard_id.removeprefix("kmw:")
                    if self._scan_runtime is not None
                    else "board-unheld"
                )

            def scan_once(self, *, respect_cadence: bool = True):
                scan_once_slugs.append(self._slug_hint)
                return super().scan_once(respect_cadence=respect_cadence)

            def scan_h1_once(self, scan_runtime, *, h1_runtime_provider):
                nonlocal in_h1_substep
                scan_h1_once_slugs.append(self._slug_hint)
                h1_runtime_types.append(type(scan_runtime))
                in_h1_substep = True
                try:
                    return super().scan_h1_once(
                        scan_runtime, h1_runtime_provider=h1_runtime_provider
                    )
                finally:
                    in_h1_substep = False

        _, scope = self._capture_scope("syn-dual", served)
        policy = self._make_policy(
            "syn-dual",
            [
                ("board-held", "t-held"),
                ("board-unheld", "t-unheld"),
            ],
        )

        eng = hd.HostDriverEngine(
            scope=scope,
            policy=policy,
            orchestrator_resolver=_SpyResolver(),
            clock=lambda: BASE_TS + 100,
            acquire_runner_lock=_spy_lock,
            open_board_store=_spy_open_store,
            coordinator_factory=_SpyCoordinator,
        )
        self.addCleanup(eng.shutdown)

        with self._enter_profile("syn-dual"):
            res = eng.run_boards()

        self.assertTrue(res["boards"]["board-held"]["ok"], res)
        self.assertEqual(scan_once_slugs, ["board-held"])
        self.assertEqual(scan_h1_once_slugs, ["board-unheld"])
        self.assertEqual(h1_runtime_types, [hd.NarrowH1ScanRuntime])

        # Unheld slug never opened runner.lock, never opened ledger.db, never called resolver in H1 path.
        self.assertEqual(lock_slugs, ["board-held"])
        self.assertTrue((bdir_held / "hermes-kanban-manual" / "runner.lock").exists())
        self.assertFalse((bdir_unheld / "hermes-kanban-manual" / "runner.lock").exists())
        self.assertFalse((bdir_unheld / "hermes-kanban-manual" / "ledger.db").exists())
        unheld_opens = [entry for entry in store_open_log if entry[0] == "board-unheld"]
        self.assertTrue(unheld_opens)
        self.assertTrue(all(open_ledger is False for _, open_ledger, _ in unheld_opens))
        self.assertEqual(resolver_calls_during_h1, [])

    # ── Detector 9 ──────────────────────────────────────────────────────────

    def test_sync_task_state_persona_collision_is_per_card_refusal(self) -> None:
        """Detector 9: ValidationError persona collision refuses only that card; other cards and boards continue."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        hs = _import_mod("host_store")

        served = ["default", "syn-orch", "syn-assignee", "syn-recip"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._create_profile("syn-assignee")
        self._create_profile("syn-recip")
        self._write_gateway_state(served)
        self._create_board("board-p1")
        self._create_board("board-p2")

        self._insert_running_card(
            "board-p1",
            task_id="t_11000001",
            assignee="syn-assignee",
            tenant="t-p1",
            run_id=1,
            started_at=BASE_TS,
        )
        self._insert_running_card(
            "board-p1",
            task_id="t_11000002",
            assignee="syn-assignee",
            tenant="t-p1",
            run_id=2,
            started_at=BASE_TS,
        )
        self._insert_running_card(
            "board-p2",
            task_id="t_22000001",
            assignee="syn-assignee",
            tenant="t-p2",
            run_id=1,
            started_at=BASE_TS,
        )

        # Pre-register 'syn-assignee' as a persona on t_11000001 in board-p1's activity.db
        # so projecting kanban.db's owner_id='syn-assignee' collides with the registered persona.
        with hs.open_board_store("board-p1", open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            bs.activity_store.seed_task(
                board_id="board-p1",
                tenant_id="t-p1",
                task_id="t_11000001",
                current_manual_run_id=1,
                owner_id="syn-old-owner",
                status="running",
                claim_token="manual:syn-old-owner",
                personas=("syn-assignee",),
            )

        _, scope = self._capture_scope("syn-orch", served)
        policy = self._make_policy(
            "syn-orch",
            [
                ("board-p1", "t-p1"),
                ("board-p2", "t-p2"),
            ],
        )

        eng = hd.HostDriverEngine(
            scope=scope,
            policy=policy,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=lambda: BASE_TS + 100,
        )
        self.addCleanup(eng.shutdown)

        with self._enter_profile("syn-orch"):
            res = eng.run_boards()

        self.assertTrue(res["boards"]["board-p1"]["ok"], res)
        self.assertTrue(res["boards"]["board-p2"]["ok"], res)
        refused = res["boards"]["board-p1"]["projection"]["refused_cards"]
        self.assertIn("t_11000001", refused)
        self.assertIn("persona", refused["t_11000001"].lower())
        self.assertNotIn("t_11000002", refused)

        # Verify Card 2 on board-p1 and Card 1 on board-p2 WERE projected cleanly.
        eng.shutdown()
        with hs.open_board_store("board-p1", open_ledger=False, open_activity=True, open_receiver=False) as bs1:
            assert bs1.activity_store is not None
            snap2 = bs1.activity_store.get_task_snapshot(
                board_id="board-p1", tenant_id="t-p1", task_id="t_11000002"
            )
            self.assertEqual(snap2.current_manual_run_id, 2)
        with hs.open_board_store("board-p2", open_ledger=False, open_activity=True, open_receiver=False) as bs2:
            assert bs2.activity_store is not None
            snap_p2 = bs2.activity_store.get_task_snapshot(
                board_id="board-p2", tenant_id="t-p2", task_id="t_22000001"
            )
            self.assertEqual(snap_p2.current_manual_run_id, 1)

    # ── Detector 10 ─────────────────────────────────────────────────────────

    def test_lease_lost_result_stops_board_and_reports_deferral(self) -> None:
        """Detector 10: driver observes lease_lost result, reports deferral, does not re-implement renewal."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        ho = _import_mod("handoff")
        wd = _import_mod("watchdog")

        served = ["default", "syn-orch", "syn-assignee"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._create_profile("syn-assignee")
        self._write_gateway_state(served)
        self._create_board("board-ll")
        self._insert_running_card(
            "board-ll", task_id="t_aa111111", assignee="syn-assignee", tenant="t-ll", run_id=1, started_at=BASE_TS
        )
        self._insert_running_card(
            "board-ll", task_id="t_aa222222", assignee="syn-assignee", tenant="t-ll", run_id=2, started_at=BASE_TS
        )
        self._insert_running_card(
            "board-ll", task_id="t_aa333333", assignee="syn-assignee", tenant="t-ll", run_id=3, started_at=BASE_TS
        )

        clock = ho.SyntheticClock(BASE_TS + 1200)
        delivered: list[str] = []

        def _sink(req):
            delivered.append(req.task_id)
            if req.task_id == "t_aa111111":
                clock.advance(305)  # expire lease before card 2
            return wd.DeliveryOutcome(
                status="accepted",
                receipt_id=f"rcpt-{req.task_id}",
                send_nonce=req.send_nonce,
            )

        _, scope = self._capture_scope("syn-orch", served)
        policy = self._make_policy("syn-orch", [("board-ll", "t-ll")])

        eng = hd.HostDriverEngine(
            scope=scope,
            policy=policy,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=clock.now,
            route_resolver=self._ok_route_resolver,
            delivery_sink=_sink,
        )
        self.addCleanup(eng.shutdown)

        with self._enter_profile("syn-orch"):
            res = eng.run_boards()

        b_res = res["boards"]["board-ll"]
        self.assertFalse(b_res["ok"])
        self.assertEqual(b_res["code"], "lease_lost")
        self.assertEqual(b_res["reason"], "lease_expired")
        self.assertEqual(b_res["deferred_task_ids"], ["t_aa222222", "t_aa333333"])
        self.assertEqual(delivered, ["t_aa111111"])

        # Static check: host_driver does not re-implement renewal itself.
        drv_source = (REPO_ROOT / "host_driver.py").read_text(encoding="utf-8")
        self.assertNotIn("renew_scanner", drv_source)

    # ── Detector 11 ─────────────────────────────────────────────────────────

    def test_board_failure_is_isolated(self) -> None:
        """Detector 11: per-board isolation for HostBoardError, RuntimeError, storage errors, and unheld H1 failures."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        hb = _import_mod("host_board")
        hs = _import_mod("host_store")

        served = ["default", "syn-orch", "syn-recip"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._create_profile("syn-recip")
        self._write_gateway_state(served)
        self._create_board("board-bad")
        self._create_board("board-good")

        def _snap_factory(slug: str):
            if slug == "board-bad":
                def _boom():
                    raise hb.HostBoardError("board_replaced", "simulated board replacement")
                return _boom
            return hb.make_snapshot_provider(slug)

        _, scope = self._capture_scope("syn-orch", served)
        policy = self._make_policy(
            "syn-orch",
            [
                ("board-bad", "t-bad"),
                ("board-good", "t-good"),
            ],
        )

        eng = hd.HostDriverEngine(
            scope=scope,
            policy=policy,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=lambda: BASE_TS + 100,
            snapshot_provider_factory=_snap_factory,
        )
        self.addCleanup(eng.shutdown)

        with self._enter_profile("syn-orch"):
            res = eng.run_boards()

        self.assertFalse(res["boards"]["board-bad"]["ok"])
        self.assertEqual(res["boards"]["board-bad"]["code"], "board_replaced")
        self.assertNotIn("error_type", res["boards"]["board-bad"])
        self.assertTrue(res["boards"]["board-good"]["ok"], res)

        # Held-board snapshot provider raises RuntimeError -> fallback snapshot_unavailable; other board ok.
        with self.subTest(case="r3a_held_runtime_error_fallback"):
            self._create_board("board-rt-bad")
            self._create_board("board-rt-good")

            def _rt_snap_factory(slug: str):
                if slug == "board-rt-bad":
                    def _boom_rt():
                        raise RuntimeError("simulated runtime snapshot error")
                    return _boom_rt
                return hb.make_snapshot_provider(slug)

            _, scope_rt = self._capture_scope("syn-orch", served)
            policy_rt = self._make_policy(
                "syn-orch",
                [
                    ("board-rt-bad", "t-rt-bad"),
                    ("board-rt-good", "t-rt-good"),
                ],
            )
            eng_rt = hd.HostDriverEngine(
                scope=scope_rt,
                policy=policy_rt,
                orchestrator_resolver=hp.build_root_orchestrator_resolver(),
                clock=lambda: BASE_TS + 100,
                snapshot_provider_factory=_rt_snap_factory,
            )
            self.addCleanup(eng_rt.shutdown)

            with self._enter_profile("syn-orch"):
                with self.assertLogs(hd.__name__, level="ERROR") as rt_logs:
                    res_rt = eng_rt.run_boards()

            b_rt_bad = res_rt["boards"]["board-rt-bad"]
            self.assertFalse(b_rt_bad["ok"])
            self.assertEqual(b_rt_bad["code"], "snapshot_unavailable")
            self.assertEqual(b_rt_bad["reason"], "snapshot_unavailable")
            self.assertIn("detail", b_rt_bad)
            self.assertIsNone(b_rt_bad["detail"])
            self.assertEqual(b_rt_bad["error_type"], "RuntimeError")
            self.assertTrue(
                any(
                    rec.exc_info is not None
                    and "board-rt-bad" in rec.getMessage()
                    and "syn-orch" in rec.getMessage()
                    for rec in rt_logs.records
                ),
                [r.getMessage() for r in rt_logs.records],
            )
            self.assertTrue(res_rt["boards"]["board-rt-good"]["ok"], res_rt)
            eng_rt.shutdown()

        # Injected open_board_store raises host_store storage error for one board -> tick error mapping + detail;
        # held board with raw board_archived storage error still drains while reporting tick error mapping + raw detail.
        with self.subTest(case="r3b_held_storage_error_tick_mapping"):
            self._create_board("board-st-bad")
            self._create_board("board-st-good")
            self._create_board("board-st-drain")

            storage_exc = hs.HostStorageError(
                "storage_permissions",
                "simulated storage permissions error",
            )
            archive_exc = hs.HostStorageError(
                "board_archived",
                "simulated board archived storage error",
                store_kind="board",
            )
            drain_trigger = {"raise_now": False}

            def _st_open_board_store(slug: str, **kwargs):
                if slug == "board-st-bad":
                    raise storage_exc
                return hs.open_board_store(slug, **kwargs)

            def _st_snap_factory(slug: str):
                base_provider = hb.make_snapshot_provider(slug)
                if slug == "board-st-drain":
                    def _drain_provider():
                        if drain_trigger["raise_now"]:
                            raise archive_exc
                        return base_provider()
                    return _drain_provider
                return base_provider

            _, scope_st = self._capture_scope("syn-orch", served)
            policy_st = self._make_policy(
                "syn-orch",
                [
                    ("board-st-bad", "t-st-bad"),
                    ("board-st-good", "t-st-good"),
                    ("board-st-drain", "t-st-drain"),
                ],
            )
            eng_st = hd.HostDriverEngine(
                scope=scope_st,
                policy=policy_st,
                orchestrator_resolver=hp.build_root_orchestrator_resolver(),
                clock=lambda: BASE_TS + 100,
                open_board_store=_st_open_board_store,
                snapshot_provider_factory=_st_snap_factory,
            )
            self.addCleanup(eng_st.shutdown)

            with self._enter_profile("syn-orch"):
                res_st1 = eng_st.run_boards()

            b_st_bad = res_st1["boards"]["board-st-bad"]
            self.assertFalse(b_st_bad["ok"])
            self.assertEqual(b_st_bad["code"], storage_exc.tick_error_code)
            self.assertEqual(b_st_bad["reason"], storage_exc.tick_error_code)
            self.assertEqual(b_st_bad["detail"], storage_exc.code)
            self.assertTrue(res_st1["boards"]["board-st-good"]["ok"], res_st1)
            self.assertTrue(res_st1["boards"]["board-st-drain"]["ok"], res_st1)
            self.assertIn("board-st-drain", eng_st.held_boards)

            drain_trigger["raise_now"] = True
            with self._enter_profile("syn-orch"):
                res_st2 = eng_st.run_boards()

            b_st_drain = res_st2["boards"]["board-st-drain"]
            self.assertFalse(b_st_drain["ok"])
            self.assertFalse(b_st_drain["held"])
            self.assertNotIn("board-st-drain", eng_st.held_boards)
            self.assertEqual(b_st_drain["code"], archive_exc.tick_error_code)
            self.assertEqual(b_st_drain["reason"], archive_exc.tick_error_code)
            self.assertEqual(b_st_drain["detail"], archive_exc.code)
            self.assertTrue(res_st2["boards"]["board-st-good"]["ok"], res_st2)
            eng_st.shutdown()

        # Unheld H1 sub-step: one recipient board raises RuntimeError, one raises storage error; other proceeds.
        with self.subTest(case="r3c_unheld_h1_isolation"):
            self._create_board("board-h1-rt-bad")
            self._create_board("board-h1-st-bad")
            self._create_board("board-h1-good")

            h1_storage_exc = hs.HostStorageError(
                "activity_schema_mismatch",
                "simulated unheld h1 activity store error",
                store_kind="activity",
            )

            def _h1_open_board_store(slug: str, **kwargs):
                if slug == "board-h1-st-bad":
                    raise h1_storage_exc
                return hs.open_board_store(slug, **kwargs)

            def _h1_snap_factory(slug: str):
                if slug == "board-h1-rt-bad":
                    def _boom_h1_rt():
                        raise RuntimeError("simulated unheld h1 runtime error")
                    return _boom_h1_rt
                return hb.make_snapshot_provider(slug)

            _, scope_h1 = self._capture_scope("syn-recip", served)
            policy_h1 = self._make_policy(
                "syn-recip",
                [
                    ("board-h1-rt-bad", "t-h1-rt-bad"),
                    ("board-h1-st-bad", "t-h1-st-bad"),
                    ("board-h1-good", "t-h1-good"),
                ],
            )
            eng_h1 = hd.HostDriverEngine(
                scope=scope_h1,
                policy=policy_h1,
                orchestrator_resolver=hp.build_root_orchestrator_resolver(),
                clock=lambda: BASE_TS + 100,
                open_board_store=_h1_open_board_store,
                snapshot_provider_factory=_h1_snap_factory,
            )
            self.addCleanup(eng_h1.shutdown)

            with self._enter_profile("syn-recip"):
                with self.assertLogs(hd.__name__, level="ERROR") as h1_logs:
                    res_h1 = eng_h1.run_boards()

            h1_rt = res_h1["boards"]["board-h1-rt-bad"]["h1_scan"]
            self.assertFalse(h1_rt["ok"])
            self.assertFalse(h1_rt["scanned"])
            self.assertEqual(h1_rt["code"], "snapshot_unavailable")
            self.assertIn("detail", h1_rt)
            self.assertIsNone(h1_rt["detail"])
            self.assertEqual(h1_rt["error_type"], "RuntimeError")

            h1_st = res_h1["boards"]["board-h1-st-bad"]["h1_scan"]
            self.assertFalse(h1_st["ok"])
            self.assertFalse(h1_st["scanned"])
            self.assertEqual(h1_st["code"], h1_storage_exc.tick_error_code)
            self.assertEqual(h1_st["detail"], h1_storage_exc.code)
            self.assertEqual(h1_st["error_type"], "HostStorageError")

            self.assertTrue(
                any(
                    rec.exc_info is not None
                    and "board-h1-rt-bad" in rec.getMessage()
                    and "syn-recip" in rec.getMessage()
                    for rec in h1_logs.records
                ),
                [r.getMessage() for r in h1_logs.records],
            )
            self.assertTrue(
                any(
                    rec.exc_info is not None
                    and "board-h1-st-bad" in rec.getMessage()
                    and "syn-recip" in rec.getMessage()
                    for rec in h1_logs.records
                ),
                [r.getMessage() for r in h1_logs.records],
            )

            h1_good = res_h1["boards"]["board-h1-good"]["h1_scan"]
            self.assertTrue(h1_good["ok"], res_h1)
            self.assertTrue(h1_good["scanned"], res_h1)
            eng_h1.shutdown()

        # Held-board raises handoff.ValidationError -> raw code tier + error_type.
        with self.subTest(case="r3a_held_validation_error_nrt"):
            ho = _import_mod("handoff")
            self._create_board("board-val-bad")
            self._create_board("board-val-good")

            def _val_snap_factory(slug: str):
                if slug == "board-val-bad":
                    def _boom_val():
                        raise ho.ValidationError("simulated validation error")
                    return _boom_val
                return hb.make_snapshot_provider(slug)

            _, scope_val = self._capture_scope("syn-orch", served)
            policy_val = self._make_policy(
                "syn-orch",
                [
                    ("board-val-bad", "t-val-bad"),
                    ("board-val-good", "t-val-good"),
                ],
            )
            eng_val = hd.HostDriverEngine(
                scope=scope_val,
                policy=policy_val,
                orchestrator_resolver=hp.build_root_orchestrator_resolver(),
                clock=lambda: BASE_TS + 100,
                snapshot_provider_factory=_val_snap_factory,
            )
            self.addCleanup(eng_val.shutdown)

            with self._enter_profile("syn-orch"):
                with self.assertLogs(hd.__name__, level="ERROR") as val_logs:
                    res_val = eng_val.run_boards()

            b_val_bad = res_val["boards"]["board-val-bad"]
            self.assertFalse(b_val_bad["ok"])
            self.assertEqual(b_val_bad["code"], "validation_error")
            self.assertEqual(b_val_bad["reason"], "validation_error")
            self.assertEqual(b_val_bad["detail"], "validation_error")
            self.assertEqual(b_val_bad["error_type"], "ValidationError")
            self.assertTrue(
                any(
                    rec.exc_info is not None
                    and "board-val-bad" in rec.getMessage()
                    and "syn-orch" in rec.getMessage()
                    for rec in val_logs.records
                ),
                [r.getMessage() for r in val_logs.records],
            )
            self.assertTrue(res_val["boards"]["board-val-good"]["ok"], res_val)
            eng_val.shutdown()

    # ── Detector 12 ─────────────────────────────────────────────────────────

    def test_scan_status_json_written_per_held_board(self) -> None:
        """Detector 12: scan-status.json written per held board with orchestrator, source, and h1_recipient_not_served."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        hs = _import_mod("host_store")
        ho = _import_mod("handoff")

        served = ["default", "syn-orch", "syn-assignee"]
        self._create_profile(
            "default",
            orchestrator_profile="syn-orch",
            overrides_yaml='board-ov:\n  orchestrator_profile: "syn-orch"\n',
        )
        self._create_profile("syn-orch")
        self._create_profile("syn-assignee")
        self._create_profile("syn-unserved")
        self._write_gateway_state(served)  # syn-unserved is NOT in served_profiles
        bdir_base = self._create_board("board-base")
        bdir_ov = self._create_board("board-ov")

        self._insert_running_card(
            "board-base",
            task_id="t_55000001",
            assignee="syn-assignee",
            tenant="t-base",
            run_id=1,
            started_at=BASE_TS,
        )

        # Seed a pending unacked handoff addressed to syn-unserved on board-base.
        clock = ho.SyntheticClock(BASE_TS + 100)
        with hs.open_board_store("board-base", open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            bs.activity_store.sync_task_state(
                "board-base",
                "t-base",
                "t_55000001",
                1,
                "syn-assignee",
                "running",
                "manual:syn-assignee",
                None,
            )
            svc = ho.OfflineHandoffService(bs.activity_store, clock)
            send_ctx = ho.PrincipalContext(
                principal_id="syn-assignee",
                scope=ho.Scope("board-base", "t-base", "t_55000001", 1),
            )
            h_res = svc.create_handoff(
                send_ctx,
                ho.HandoffPayload(
                    request_id="req-unserved-1",
                    recipient_id="syn-unserved",
                    report_kind="intermediate",
                    summary="handoff to unserved",
                    completed="part1",
                    remaining="part2",
                    next_action="ack",
                ),
            )
            attempts_before = len(bs.activity_store.list_attempts(h_res.handoff_id))

        clock.advance(1000)

        _, scope = self._capture_scope("syn-orch", served)
        policy = self._make_policy(
            "syn-orch",
            [
                ("board-base", "t-base"),
                ("board-ov", "t-ov"),
            ],
        )

        eng = hd.HostDriverEngine(
            scope=scope,
            policy=policy,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=clock.now,
        )
        self.addCleanup(eng.shutdown)

        with self._enter_profile("syn-orch"):
            res = eng.run_boards()

        self.assertTrue(res["boards"]["board-base"]["ok"], res)
        self.assertTrue(res["boards"]["board-ov"]["ok"], res)

        status_base_path = bdir_base / "hermes-kanban-manual" / "scan-status.json"
        status_ov_path = bdir_ov / "hermes-kanban-manual" / "scan-status.json"
        self.assertTrue(status_base_path.exists())
        self.assertTrue(status_ov_path.exists())
        self.assertEqual(os.lstat(status_base_path).st_mode & 0o077, 0)
        self.assertEqual(os.lstat(status_ov_path).st_mode & 0o077, 0)

        status_base = json.loads(status_base_path.read_text(encoding="utf-8"))
        status_ov = json.loads(status_ov_path.read_text(encoding="utf-8"))

        self.assertEqual(status_base["orchestrator"], "syn-orch")
        self.assertEqual(status_base["orchestrator_source"], "base")
        self.assertEqual(status_ov["orchestrator"], "syn-orch")
        self.assertEqual(status_ov["orchestrator_source"], "override")

        not_served = status_base["h1_recipient_not_served"]
        self.assertEqual(len(not_served), 1)
        self.assertEqual(not_served[0]["handoff_id"], h_res.handoff_id)
        self.assertEqual(not_served[0]["recipient_id"], "syn-unserved")
        self.assertEqual(not_served[0]["reason"], "h1_recipient_not_served")

        # No new attempt was admitted for the unserved recipient.
        eng.shutdown()
        with hs.open_board_store("board-base", open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            self.assertEqual(len(bs.activity_store.list_attempts(h_res.handoff_id)), attempts_before)

    # ── Detector 13 ─────────────────────────────────────────────────────────

    def test_task_state_projection_running_and_left_running(self) -> None:
        """Detector 13 (run-id rule): left-running keeps run_id/progress_seq, never-projected gets no row, missing gets no write + diagnostic."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        hs = _import_mod("host_store")
        ho = _import_mod("handoff")
        from hermes_cli import kanban_db

        served = ["default", "syn-orch", "syn-assignee"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._create_profile("syn-assignee")
        self._write_gateway_state(served)
        self._create_board("board-proj")

        self._insert_running_card(
            "board-proj",
            task_id="t_aa000111",
            assignee="syn-assignee",
            tenant="t-proj",
            run_id=7,
            started_at=BASE_TS,
        )
        self._insert_non_running_card(
            "board-proj",
            task_id="t_bb000222",
            assignee="syn-assignee",
            tenant="t-proj",
            status="ready",
            created_at=BASE_TS,
        )
        self._insert_running_card(
            "board-proj",
            task_id="t_cc000333",
            assignee="syn-assignee",
            tenant="t-proj",
            run_id=9,
            started_at=BASE_TS,
        )

        clock = ho.SyntheticClock(BASE_TS + 100)
        _, scope = self._capture_scope("syn-orch", served)
        policy = self._make_policy("syn-orch", [("board-proj", "t-proj")])

        eng = hd.HostDriverEngine(
            scope=scope,
            policy=policy,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=clock.now,
        )
        self.addCleanup(eng.shutdown)

        # Tick 1: projects running cards t_aa000111 (run 7) and t_cc000333 (run 9); never-projected t_bb000222 gets no row.
        with self._enter_profile("syn-orch"):
            r1 = eng.run_boards()
        self.assertTrue(r1["boards"]["board-proj"]["ok"], r1)

        # Record novel progress on t_aa000111 so progress_seq == 1.
        with hs.open_board_store("board-proj", open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            svc = ho.OfflineHandoffService(bs.activity_store, clock)
            prog_ctx = ho.PrincipalContext(
                principal_id="syn-assignee",
                scope=ho.Scope("board-proj", "t-proj", "t_aa000111", 7),
            )
            svc.record_progress(prog_ctx, evidence="step-1-complete")
            snap_before = bs.activity_store.get_task_snapshot(
                board_id="board-proj", tenant_id="t-proj", task_id="t_aa000111"
            )
            self.assertEqual(snap_before.progress_seq, 1)
            with self.assertRaises(ho.ScopeMismatchError):
                bs.activity_store.get_task_snapshot(
                    board_id="board-proj", tenant_id="t-proj", task_id="t_bb000222"
                )

        # Transition t_aa000111 out of running (current_run_id=NULL, claim_lock=NULL, status='scheduled'),
        # and delete t_cc000333 from kanban.db (natively missing).
        kconn = sqlite3.connect(str(kanban_db.kanban_db_path("board-proj")))
        try:
            kconn.execute(
                "UPDATE tasks SET status = 'scheduled', current_run_id = NULL, claim_lock = NULL WHERE id = ?",
                ("t_aa000111",),
            )
            kconn.execute("DELETE FROM task_runs WHERE task_id = ?", ("t_cc000333",))
            kconn.execute("DELETE FROM tasks WHERE id = ?", ("t_cc000333",))
            kconn.commit()
        finally:
            kconn.close()

        # Tick 2: projects left-running t_aa000111 preserving run_id=7 & progress_seq=1,
        # skips never-projected t_bb000222, emits task_state_card_missing for t_cc000333 without writing it.
        clock.advance(60)
        with self._enter_profile("syn-orch"):
            r2 = eng.run_boards()
        self.assertTrue(r2["boards"]["board-proj"]["ok"], r2)
        diags = r2["boards"]["board-proj"]["projection"]["diagnostics"]
        self.assertTrue(
            any(
                d.get("code") == "task_state_card_missing" and d.get("task_id") == "t_cc000333"
                for d in diags
            ),
            diags,
        )

        eng.shutdown()
        with hs.open_board_store("board-proj", open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            snap_a = bs.activity_store.get_task_snapshot(
                board_id="board-proj", tenant_id="t-proj", task_id="t_aa000111"
            )
            self.assertEqual(snap_a.current_manual_run_id, 7)
            self.assertEqual(snap_a.progress_seq, 1)
            self.assertEqual(snap_a.status, "scheduled")
            self.assertIsNone(snap_a.claim_token)
            self.assertEqual(snap_a.hold_reason, "scheduled")

            # Never-projected non-running card still has no row.
            with self.assertRaises(ho.ScopeMismatchError):
                bs.activity_store.get_task_snapshot(
                    board_id="board-proj", tenant_id="t-proj", task_id="t_bb000222"
                )

            # Missing card was NOT rewritten (still retains its original row unmodified).
            snap_c = bs.activity_store.get_task_snapshot(
                board_id="board-proj", tenant_id="t-proj", task_id="t_cc000333"
            )
            self.assertEqual(snap_c.status, "running")
            self.assertEqual(snap_c.current_manual_run_id, 9)

    # ── Detector 14 ─────────────────────────────────────────────────────────

    def test_driver_static_constraints(self) -> None:
        """Detector 14: AST/grep checks for (a), (b), (c), and no quiesce_scanner/reconcile_shard calls."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")

        drv_path = REPO_ROOT / "host_driver.py"
        self.assertTrue(drv_path.is_file())
        source = drv_path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(drv_path))

        # (a) No HostStorageError handler or reference.
        self.assertNotIn("HostStorageError", source)
        for node in ast.walk(tree):
            if isinstance(node, ast.Name):
                self.assertNotEqual(node.id, "HostStorageError")
            elif isinstance(node, ast.Attribute):
                self.assertNotEqual(node.attr, "HostStorageError")

        # (b) Never opens, creates, locks, or probes .dispatcher.lock or *.dispatch.lock.
        for forbidden in (
            ".dispatcher.lock",
            ".dispatch.lock",
            "dispatch.lock",
            "_dispatch_tick_lock",
            "_acquire_singleton_lock",
            "kanban_db_connect",
        ):
            self.assertNotIn(forbidden, source)

        # No direct quiesce_scanner, reconcile_shard, or renew_scanner calls.
        for forbidden_call in ("quiesce_scanner", "reconcile_shard", "renew_scanner"):
            for node in ast.walk(tree):
                if isinstance(node, ast.Call):
                    fn = node.func
                    if isinstance(fn, ast.Attribute):
                        self.assertNotEqual(fn.attr, forbidden_call)
                    elif isinstance(fn, ast.Name):
                        self.assertNotEqual(fn.id, forbidden_call)
                elif isinstance(node, ast.Attribute):
                    self.assertNotEqual(node.attr, forbidden_call)

        # (c) Board slug 'default' excluded at runtime even if injected list_boards returns it.
        served = ["default", "syn-orch"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._write_gateway_state(served)
        _, scope = self._capture_scope("syn-orch", served)
        policy = self._make_policy("syn-orch", [("board-alpha", "t-alpha")])
        eng = hd.HostDriverEngine(
            scope=scope,
            policy=policy,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=lambda: BASE_TS + 100,
            list_boards=lambda names: ("default",),
        )
        self.addCleanup(eng.shutdown)
        with self._enter_profile("syn-orch"):
            res = eng.run_boards()
        self.assertNotIn("default", res["boards"])

    # ── Detector 15 ─────────────────────────────────────────────────────────

    def test_e4a3_recipient_board_with_unset_base_still_delivers_h1(self) -> None:
        """Detector 15: unset base orchestrator still runs H1 sub-step after board/policy checks and sync_task_state."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        hs = _import_mod("host_store")
        ho = _import_mod("handoff")
        wd = _import_mod("watchdog")

        served = ["default", "syn-recip", "syn-assignee"]
        self._create_profile("default", orchestrator_profile="")  # base UNSET
        self._create_profile("syn-recip")
        self._create_profile("syn-assignee")
        self._write_gateway_state(served)
        bdir = self._create_board("board-uobs")
        self._insert_running_card(
            "board-uobs",
            task_id="t_77000001",
            assignee="syn-assignee",
            tenant="t-uobs",
            run_id=1,
            started_at=BASE_TS,
        )

        # Seed a pending unacked handoff addressed to syn-recip.
        clock = ho.SyntheticClock(BASE_TS + 100)
        with hs.open_board_store("board-uobs", open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            bs.activity_store.seed_task(
                board_id="board-uobs",
                tenant_id="t-uobs",
                task_id="t_77000001",
                current_manual_run_id=1,
                owner_id="syn-assignee",
                status="running",
                claim_token="manual:syn-assignee",
                eligible_recipients=("syn-recip",),
            )
            svc = ho.OfflineHandoffService(bs.activity_store, clock)
            send_ctx = ho.PrincipalContext(
                principal_id="syn-assignee",
                scope=ho.Scope("board-uobs", "t-uobs", "t_77000001", 1),
            )
            h_res = svc.create_handoff(
                send_ctx,
                ho.HandoffPayload(
                    request_id="req-uobs-1",
                    recipient_id="syn-recip",
                    report_kind="decision",
                    summary="need recip ack",
                    completed="c1",
                    remaining="r1",
                    next_action="ack",
                ),
            )
            # Resolve initial attempt so cooldown elapses and reminder becomes due.
            assert h_res.notification.attempt_id is not None
            scan_ctx = ho.PrincipalContext(
                principal_id="syn-assignee",
                scope=ho.Scope("board-uobs", "t-uobs", "t_77000001", 1),
            )
            svc.record_attempt_result(
                scan_ctx,
                handoff_id=h_res.handoff_id,
                attempt_id=h_res.notification.attempt_id,
                outcome="delivered_unacked",
                detail="initial_sent",
            )

        clock.advance(950)  # past 900s H1 reminder cooldown

        delivered_h1: list[tuple[str, str]] = []

        def _h1_sink(req):
            delivered_h1.append((req.kind, req.handoff_id or ""))
            return wd.DeliveryOutcome(
                status="accepted",
                receipt_id=f"rcpt-h1-{req.handoff_id}",
                send_nonce=req.send_nonce,
                live_receipt=True,
            )

        _, scope = self._capture_scope("syn-recip", served)
        policy = self._make_policy("syn-recip", [("board-uobs", "t-uobs")])

        eng = hd.HostDriverEngine(
            scope=scope,
            policy=policy,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=clock.now,
            route_resolver=self._ok_route_resolver,
            delivery_sink=_h1_sink,
        )
        self.addCleanup(eng.shutdown)

        with self._enter_profile("syn-recip"):
            res = eng.run_boards()

        b_res = res["boards"]["board-uobs"]
        self.assertEqual(b_res["runner_reason"], "orchestrator_base_unset")
        self.assertFalse((bdir / "hermes-kanban-manual" / "runner.lock").exists())
        self.assertFalse((bdir / "hermes-kanban-manual" / "ledger.db").exists())
        self.assertTrue(b_res["h1_scan"]["ok"], b_res)
        self.assertTrue(b_res["h1_scan"]["scanned"], b_res)
        self.assertEqual(delivered_h1, [("h1_reminder", h_res.handoff_id)])

    # ── Detector 16 ─────────────────────────────────────────────────────────

    def test_assignee_gate_built_only_after_dispatcher_guard_passes(self) -> None:
        """Detector 16: dispatcher guard refused -> assignee gate never constructed and zero runtimes minted."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        hb = _import_mod("host_board")

        served = ["default", "syn-orch", "syn-assignee"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._create_profile("syn-assignee")
        self._write_gateway_state(served)
        self._create_board("board-dg")
        self._insert_running_card(
            "board-dg",
            task_id="t_99000001",
            assignee="syn-assignee",
            tenant="t-dg",
            run_id=1,
            started_at=BASE_TS,
        )

        gate_builds = 0
        guard_state = {"ok": False, "reason": "dispatch_in_gateway_enabled"}

        def _spy_gate_builder():
            nonlocal gate_builds
            gate_builds += 1
            return hb.build_assignee_gate()

        def _guard():
            return (guard_state["ok"], guard_state["reason"])

        # Test both runner path and unheld H1 recipient path.
        _, scope_runner = self._capture_scope("syn-orch", served)
        policy_runner = self._make_policy("syn-orch", [("board-dg", "t-dg")])
        eng_runner = hd.HostDriverEngine(
            scope=scope_runner,
            policy=policy_runner,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=lambda: BASE_TS + 100,
            dispatcher_guard=_guard,
            assignee_gate_builder=_spy_gate_builder,
        )
        self.addCleanup(eng_runner.shutdown)

        _, scope_recip = self._capture_scope("syn-assignee", served)
        policy_recip = self._make_policy("syn-assignee", [("board-dg", "t-dg")])
        eng_recip = hd.HostDriverEngine(
            scope=scope_recip,
            policy=policy_recip,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=lambda: BASE_TS + 100,
            dispatcher_guard=_guard,
            assignee_gate_builder=_spy_gate_builder,
        )
        self.addCleanup(eng_recip.shutdown)

        with self._enter_profile("syn-orch"):
            r_refused = eng_runner.run_boards()
        with self._enter_profile("syn-assignee"):
            h_refused = eng_recip.run_boards()

        self.assertEqual(gate_builds, 0)
        self.assertEqual(r_refused["boards"]["board-dg"]["scan"]["skipped_reason"], "dispatch_in_gateway_enabled")
        self.assertEqual(h_refused["boards"]["board-dg"]["h1_scan"]["skipped_reason"], "dispatch_in_gateway_enabled")

        # Once guard passes, gate IS constructed.
        guard_state["ok"] = True
        guard_state["reason"] = "ok"
        with self._enter_profile("syn-orch"):
            r_ok = eng_runner.run_boards()
        self.assertTrue(r_ok["boards"]["board-dg"]["scan"]["scanned"])
        self.assertGreaterEqual(gate_builds, 1)

    # ── Driver Wiring Detector 1 ────────────────────────────────────────────

    def test_connect_spawns_single_driver_and_unload_quiesces(self) -> None:
        """Driver Wiring Detector 1: connect/reconnect spawns one kmw-runner, single host_unload (no watchdog on_unload), runner.lock released only after drain."""
        pkg = _load_package()
        hb = _import_mod("host_board")
        wd = _import_mod("watchdog")
        el = _import_mod("episode_ledger")

        served = ["default", "syn-orch", "syn-assignee"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._create_profile("syn-assignee")
        self._write_gateway_state(served)
        bdir = self._create_board("board-wire")
        self._insert_running_card(
            "board-wire",
            task_id="t_aa550001",
            assignee="syn-assignee",
            tenant="t-wire",
            run_id=1,
            started_at=BASE_TS,
        )

        policy_data = {
            "version": 2,
            "boards": [
                {
                    "board": "board-wire",
                    "tenant": "t-wire",
                    "activity_tools": True,
                }
            ],
            "self_delivery": {
                "origin": {"platform": "syn", "chat_id": "chat-syn-orch"},
            },
        }
        ctx = _FakeHostRegisterContext(
            owner_profile="syn-orch",
            served_profiles=served,
            policy_data=policy_data,
        )
        adapter = _FakeAdapter(connected=True)

        # Pause inside scan_once's second snapshot_provider call (while _scan_lock, active lease, and runner.lock are held).
        orig_make_provider = hb.make_snapshot_provider
        in_scan = threading.Event()
        release_scan = threading.Event()
        snap_calls = {"count": 0}

        def _pausing_provider_factory(slug: str):
            base_provider = orig_make_provider(slug)
            if slug != "board-wire":
                return base_provider

            def _wrapped():
                snap_calls["count"] += 1
                res = base_provider()
                if snap_calls["count"] == 2:
                    in_scan.set()
                    release_scan.wait(timeout=30.0)
                return res

            return _wrapped

        with patch.object(hb, "make_snapshot_provider", side_effect=_pausing_provider_factory):
            with self._enter_profile("syn-orch"):
                pkg.register(ctx)

            # Lifecycle + H1 tools registered; exactly one platform handler and one on_unload (NOT watchdog's shutdown).
            for tool_name in (
                "kanban_start",
                "kanban_pause",
                "kanban_resume",
                "kanban_finish",
                "kanban_handoff",
                "kanban_ack",
                "kanban_progress",
                "kanban_manual_heartbeat",
            ):
                self.assertIn(tool_name, ctx.tools)

            self.assertEqual(len(ctx.platform_handlers), 1)
            platform_name, factory = ctx.platform_handlers[0]
            self.assertEqual(platform_name, "syn")
            self.assertTrue(callable(factory))

            self.assertEqual(len(ctx.unload_callbacks), 1)
            host_unload = ctx.unload_callbacks[0]
            self.assertTrue(callable(host_unload))
            self.assertNotIsInstance(getattr(host_unload, "__self__", None), wd.H1Coordinator)
            self.assertNotEqual(getattr(host_unload, "__name__", ""), "shutdown")

            async def _scenario():
                with self._enter_profile("syn-orch"):
                    factory(None, adapter)  # initial connect
                    factory(None, adapter)  # reconnect must not re-spawn

                self.assertEqual(len(ctx.spawned_tasks), 1)
                task_name, task = ctx.spawned_tasks[0]
                self.assertEqual(task_name, "kmw-runner")

                # Wait until the worker thread is inside scan_once with runner.lock and active lease held.
                self.assertTrue(await asyncio.to_thread(in_scan.wait, 30.0))

                # Unload while in flight: cancels driver task and requests non-blocking drain (deferred).
                host_unload()
                await asyncio.sleep(0)

                # runner.lock MUST still be held while drain is deferred.
                probe_busy = hb.acquire_board_runner_lock(
                    "board-wire",
                    profile="syn-probe",
                    instance="probe-busy",
                    clock=lambda: BASE_TS + 1200,
                )
                if probe_busy.acquired and probe_busy.lease is not None:
                    probe_busy.lease.release()
                self.assertFalse(probe_busy.acquired)
                self.assertEqual(probe_busy.reason, "runner_contended")

                # Unblock the in-flight scan -> quiesces, reconciles, and releases runner.lock.
                release_scan.set()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

                # Wait until the worker thread finishes post-drain release of runner.lock.
                released = False
                for _ in range(200):
                    probe_after = hb.acquire_board_runner_lock(
                        "board-wire",
                        profile="syn-probe",
                        instance="probe-after",
                        clock=lambda: BASE_TS + 1200,
                    )
                    if probe_after.acquired and probe_after.lease is not None:
                        probe_after.lease.release()
                        released = True
                        break
                    await asyncio.sleep(0.01)
                self.assertTrue(released, "runner.lock was not released after drain completed")

                # Idempotent repeated unload calls.
                host_unload()
                host_unload()

                # Calling factory again after unload must not spawn a new task.
                with self._enter_profile("syn-orch"):
                    factory(None, adapter)
                self.assertEqual(len(ctx.spawned_tasks), 1)

            asyncio.run(_scenario())

        # Verify via public read_diagnostics that the ledger shard was quiesced cleanly.
        ledger_path = bdir / "hermes-kanban-manual" / "ledger.db"
        conn = sqlite3.connect(str(ledger_path))
        self.addCleanup(conn.close)
        diag = el.read_diagnostics(conn, shard_id="kmw:board-wire")
        self.assertEqual(len(diag.shards), 1)
        self.assertEqual(diag.shards[0].state, "quiesced")

    # ── Driver Wiring Detector 2 ────────────────────────────────────────────

    def test_monitor_reconnect_and_consent_drift(self):
        hd = _import_mod("host_driver")
        served = ["default", "syn-orch"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._write_gateway_state(served)
        status = self._create_board("board-wire") / "hermes-kanban-manual" / "scan-status.json"
        policy = {"version": 2, "boards": [{"board": "board-wire", "tenant": "t-wire", "activity_tools": True}]}

        class Context(_FakeHostRegisterContext):
            consent = False

            def _gateway_injection_allowed(self):
                return self.consent

        ctx = Context(owner_profile="syn-orch", served_profiles=served, policy_data=policy)

        async def scenario():
            self.assertFalse(hd.wire_host_driver(ctx).registered)
            self.assertFalse(ctx.platform_handlers)
            ctx.consent = True
            policy["self_delivery"] = None
            self.assertFalse(hd.wire_host_driver(ctx).registered)
            del policy["self_delivery"]
            reg = hd.wire_host_driver(ctx)
            factories = dict(ctx.platform_handlers)
            old, replacement, peer = _FakeAdapter(), _FakeAdapter(connected=False), _FakeAdapter(connected=False)
            try:
                factories["slack"](None, old)
                factories["a2a"](None, peer)
                factories["slack"](None, replacement)
                self.assertEqual(len(ctx.spawned_tasks), 1)
                self.assertEqual((await reg.driver.tick_once(old))["reason"], "adapter_disconnected")
                self.assertFalse(status.exists())
                peer.is_connected = True
                self.assertTrue((await reg.driver.tick_once(old))["boards"]["board-wire"]["ok"])
                before = status.read_bytes()
                ctx.consent = False
                self.assertFalse((await reg.driver.tick_once(old))["ok"])
                ctx.consent = True
                policy["self_delivery"] = {"origin": {"platform": "slack", "chat_id": "D123"}}
                self.assertFalse((await reg.driver.tick_once(old))["ok"])
                self.assertEqual(status.read_bytes(), before)
            finally:
                reg.unload()
                await asyncio.wait([reg.driver.task], timeout=5)
                self.assertTrue(reg.driver.task.done())
                if not reg.driver.task.cancelled():
                    reg.driver.task.result()
            factories["a2a"](None, peer)
            self.assertEqual(len(ctx.spawned_tasks), 1)
            configured = hd.wire_host_driver(ctx)
            self.addCleanup(configured.unload)
            del policy["self_delivery"]
            self.assertEqual(configured.driver._engine.run_boards()["reason"], "driver_policy_changed")
            self.assertEqual(status.read_bytes(), before)

        with self._enter_profile("syn-orch"):
            asyncio.run(scenario())

    def test_register_without_self_delivery_registers_no_driver(self) -> None:
        """Without consent or tenant, no self_delivery means tools only; registration errors stay isolated."""
        pkg = _load_package()
        hd = _import_mod("host_driver")

        served = ["default", "syn-worker", "syn-recip", "syn-orch"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-worker")
        self._create_profile("syn-recip")
        self._create_profile("syn-orch")
        self._write_gateway_state(served)

        # (a) No self_delivery, stale-only (tenant=None, activity_tools=False) -> tools only, no handler, no on_unload.
        with self.subTest(case="no_self_delivery_stale_only"):
            pol_worker = {
                "version": 2,
                "boards": [
                    {
                        "board": "board-nsd",
                        "tenant": None,
                        "activity_tools": False,
                    }
                ],
            }
            ctx_w = _FakeHostRegisterContext(
                owner_profile="syn-worker",
                served_profiles=served,
                policy_data=pol_worker,
            )
            with self._enter_profile("syn-worker"):
                pkg.register(ctx_w)

            self.assertIn("kanban_start", ctx_w.tools)
            self.assertIn("kanban_handoff", ctx_w.tools)
            self.assertEqual(ctx_w.platform_handlers, [])
            self.assertEqual(ctx_w.unload_callbacks, [])
            self.assertEqual(ctx_w.spawned_tasks, [])

        # (b) No self_delivery with non-null tenant board -> tools only + self_delivery_unconfigured log.
        with self.subTest(case="no_self_delivery_tenant_board_logs"):
            pol_recip = {
                "version": 2,
                "boards": [
                    {
                        "board": "board-nsd",
                        "tenant": "t-nsd",
                        "activity_tools": True,
                    }
                ],
            }
            ctx_r = _FakeHostRegisterContext(
                owner_profile="syn-recip",
                served_profiles=served,
                policy_data=pol_recip,
            )
            with self._enter_profile("syn-recip"):
                with self.assertLogs(hd.__name__, level="WARNING") as cm:
                    pkg.register(ctx_r)

            self.assertIn("kanban_start", ctx_r.tools)
            self.assertIn("kanban_handoff", ctx_r.tools)
            self.assertEqual(ctx_r.platform_handlers, [])
            self.assertEqual(ctx_r.unload_callbacks, [])
            self.assertEqual(ctx_r.spawned_tasks, [])
            self.assertTrue(
                any("self_delivery_unconfigured" in m for m in cm.output),
                cm.output,
            )

        # (c) Failure in host wiring leaves lifecycle/H1 tools registered, is logged, and never raises.
        with self.subTest(case="host_register_failure_logged_and_never_raises"):
            pol_fail = {
                "version": 2,
                "boards": [
                    {
                        "board": "board-nsd",
                        "tenant": "t-nsd",
                        "activity_tools": True,
                    }
                ],
                "self_delivery": {
                    "origin": {"platform": "syn", "chat_id": "chat-syn-orch"},
                },
            }

            class _FailingRegisterCtx(_FakeHostRegisterContext):
                def register_platform_handler(self, platform: str, factory) -> None:
                    raise RuntimeError("simulated platform handler failure")

            ctx_f = _FailingRegisterCtx(
                owner_profile="syn-orch",
                served_profiles=served,
                policy_data=pol_fail,
            )
            with self._enter_profile("syn-orch"):
                with self.assertLogs(pkg.__name__, level="ERROR") as cm_err:
                    pkg.register(ctx_f)

            for tool_name in (
                "kanban_start",
                "kanban_pause",
                "kanban_resume",
                "kanban_finish",
                "kanban_handoff",
                "kanban_ack",
                "kanban_progress",
                "kanban_manual_heartbeat",
            ):
                self.assertIn(tool_name, ctx_f.tools)
            self.assertEqual(ctx_f.unload_callbacks, [])
            self.assertTrue(any(rec.exc_info is not None for rec in cm_err.records))

    # ── Driver Wiring Detector 3 ────────────────────────────────────────────

    def test_factory_requires_owner_scope_at_connect(self) -> None:
        """Driver Wiring Detector 3: factory checks (1)(2)(4) at connect; (3) served is enforced per tick."""
        pkg = _load_package()
        hd = _import_mod("host_driver")

        served = ["default", "syn-orch", "syn-other"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._create_profile("syn-other")
        self._write_gateway_state(served)

        policy_data = {
            "version": 2,
            "boards": [
                {
                    "board": "board-scope",
                    "tenant": "t-scope",
                    "activity_tools": True,
                }
            ],
            "self_delivery": {
                "origin": {"platform": "syn", "chat_id": "chat-syn-orch"},
            },
        }
        ctx = _FakeHostRegisterContext(
            owner_profile="syn-orch",
            served_profiles=served,
            policy_data=policy_data,
        )
        adapter = _FakeAdapter(connected=False)

        with self._enter_profile("syn-orch"):
            pkg.register(ctx)

        self.assertEqual(len(ctx.platform_handlers), 1)
        _, factory = ctx.platform_handlers[0]
        self.assertEqual(len(ctx.unload_callbacks), 1)
        host_unload = ctx.unload_callbacks[0]

        run_boards_calls = 0

        def _spy_run_boards(_self_eng):
            nonlocal run_boards_calls
            run_boards_calls += 1
            return {"ok": True, "reason": "ok", "boards": {}}

        async def _scenario():
            # (a) ambient != owner -> no spawn.
            with self._enter_profile("syn-other"):
                factory(None, adapter)
            self.assertEqual(ctx.spawned_tasks, [])

            # (b) owner not in served_profiles at connect -> spawns once; first tick skipped with scope_owner_not_served.
            self._write_gateway_state(["default", "syn-other"])
            with patch.object(
                hd.HostDriverEngine,
                "run_boards",
                autospec=True,
                side_effect=_spy_run_boards,
            ):
                with self._enter_profile("syn-orch"):
                    factory(None, _FakeAdapter(connected=True))
                self.assertEqual(len(ctx.spawned_tasks), 1)
                self.assertEqual(ctx.spawned_tasks[0][0], "kmw-runner")

                with self.assertLogs(hd.__name__, level="WARNING") as cm_not_served:
                    await asyncio.sleep(0)
                self.assertTrue(
                    any("scope_owner_not_served" in m for m in cm_not_served.output),
                    cm_not_served.output,
                )
                self.assertEqual(run_boards_calls, 0)

                host_unload()
                try:
                    await ctx.spawned_tasks[0][1]
                except asyncio.CancelledError:
                    pass

            # (b2) no runtime status record at connect (fresh gateway) -> spawns once.
            state_path = self._hermes_home / "gateway_state.json"
            if state_path.exists():
                state_path.unlink()
            self.assertFalse(state_path.exists())

            ctx_b2 = _FakeHostRegisterContext(
                owner_profile="syn-orch",
                served_profiles=served,
                policy_data=policy_data,
            )
            with self._enter_profile("syn-orch"):
                pkg.register(ctx_b2)
            self.assertEqual(len(ctx_b2.platform_handlers), 1)
            _, factory_b2 = ctx_b2.platform_handlers[0]
            self.assertEqual(len(ctx_b2.unload_callbacks), 1)
            host_unload_b2 = ctx_b2.unload_callbacks[0]

            with self._enter_profile("syn-orch"):
                factory_b2(None, adapter)
            self.assertEqual(len(ctx_b2.spawned_tasks), 1)
            self.assertEqual(ctx_b2.spawned_tasks[0][0], "kmw-runner")

            host_unload_b2()
            try:
                await ctx_b2.spawned_tasks[0][1]
            except asyncio.CancelledError:
                pass

            # (c) valid owner scope + served -> spawns exactly once, then clean unload.
            self._write_gateway_state(served)
            ctx_c = _FakeHostRegisterContext(
                owner_profile="syn-orch",
                served_profiles=served,
                policy_data=policy_data,
            )
            with self._enter_profile("syn-orch"):
                pkg.register(ctx_c)
            self.assertEqual(len(ctx_c.platform_handlers), 1)
            _, factory_c = ctx_c.platform_handlers[0]
            self.assertEqual(len(ctx_c.unload_callbacks), 1)
            host_unload_c = ctx_c.unload_callbacks[0]

            with self._enter_profile("syn-orch"):
                factory_c(None, adapter)
            self.assertEqual(len(ctx_c.spawned_tasks), 1)
            self.assertEqual(ctx_c.spawned_tasks[0][0], "kmw-runner")

            host_unload_c()
            try:
                await ctx_c.spawned_tasks[0][1]
            except asyncio.CancelledError:
                pass

        asyncio.run(_scenario())

    # ── Driver Wiring Detector 4 ────────────────────────────────────────────

    def test_f1_init_no_bare_watchdog_import(self) -> None:
        """Driver Wiring Detector 4: AST over __init__.py has no bare 'import watchdog' or 'from watchdog import'."""
        init_path = REPO_ROOT / "__init__.py"
        source = init_path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(init_path))

        found_relative_watchdog = False
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    self.assertNotEqual(alias.name, "watchdog")
                    self.assertFalse(alias.name.startswith("watchdog."))
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                if node.level == 0:
                    self.assertNotEqual(mod, "watchdog")
                    self.assertFalse(mod.startswith("watchdog."))
                elif mod == "watchdog" and any(a.name == "register_h1_tools" for a in node.names):
                    found_relative_watchdog = True

        self.assertTrue(
            found_relative_watchdog,
            "Expected package-relative 'from .watchdog import register_h1_tools' in __init__.py",
        )

    # ── Driver Wiring Detector 6 ────────────────────────────────────────────

    def test_deferred_drain_uses_actual_quiesce_time(self) -> None:
        """Driver Wiring Detector 6: deferred drain uses actual quiesce clock (not request-time pin) + immediate-drain control."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        ho = _import_mod("handoff")
        wd = _import_mod("watchdog")
        el = _import_mod("episode_ledger")

        served = ["default", "syn-orch", "syn-assignee"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._create_profile("syn-assignee")
        self._write_gateway_state(served)

        # Subcase A: Deferred drain where injected clock advances between drain() request and in-flight finally.
        with self.subTest(case="deferred_drain_actual_quiesce_time"):
            bdir_def = self._create_board("board-qd-def")
            self._insert_running_card(
                "board-qd-def",
                task_id="t_dd100001",
                assignee="syn-assignee",
                tenant="t-qd-def",
                run_id=1,
                started_at=BASE_TS,
            )

            t1 = BASE_TS + 1200
            clock_def = ho.SyntheticClock(t1)
            in_send = threading.Event()
            release_send = threading.Event()

            def _sink_def(req):
                in_send.set()
                release_send.wait(timeout=30.0)
                return wd.DeliveryOutcome(
                    status="accepted",
                    receipt_id=f"rcpt-{req.task_id}",
                    send_nonce=req.send_nonce,
                )

            _, scope_def = self._capture_scope("syn-orch", served)
            policy_def = self._make_policy("syn-orch", [("board-qd-def", "t-qd-def")])
            eng_def = hd.HostDriverEngine(
                scope=scope_def,
                policy=policy_def,
                orchestrator_resolver=hp.build_root_orchestrator_resolver(),
                clock=clock_def.now,
                route_resolver=self._ok_route_resolver,
                delivery_sink=_sink_def,
            )
            self.addCleanup(eng_def.shutdown)

            t_worker = threading.Thread(
                target=lambda: self._run_under_profile(eng_def, "syn-orch")
            )
            t_worker.start()
            self.assertTrue(in_send.wait(timeout=30.0))

            # Request deferred drain at t1 with NO pinned now_ts.
            d1 = eng_def.drain("board-qd-def", blocking=False)
            self.assertTrue(d1["deferred"])
            self.assertIn("board-qd-def", eng_def.held_boards)

            # Advance clock to t2 BEFORE in-flight scan reaches its finally block.
            clock_def.advance(175)
            t2 = clock_def.now()
            self.assertEqual(t2, t1 + 175)

            release_send.set()
            t_worker.join(timeout=30.0)
            self.assertFalse(t_worker.is_alive())

            # Finalize drain (no pinned now_ts) -> releases lock and closes store.
            d2 = eng_def.drain("board-qd-def", blocking=False)
            self.assertFalse(d2["deferred"])
            self.assertTrue(d2["released"])

            ledger_path = bdir_def / "hermes-kanban-manual" / "ledger.db"
            conn = sqlite3.connect(str(ledger_path))
            self.addCleanup(conn.close)
            diag = el.read_diagnostics(conn, shard_id="kmw:board-qd-def")
            self.assertEqual(len(diag.shards), 1)
            self.assertEqual(diag.shards[0].state, "quiesced")
            self.assertEqual(diag.shards[0].updated_at, float(t2))
            self.assertNotEqual(diag.shards[0].updated_at, float(t1))

        # Subcase B: Immediate-drain control (no in-flight scan).
        with self.subTest(case="immediate_drain_control"):
            bdir_imm = self._create_board("board-qd-imm")
            t1_imm = BASE_TS + 1200
            clock_imm = ho.SyntheticClock(t1_imm)

            _, scope_imm = self._capture_scope("syn-orch", served)
            policy_imm = self._make_policy("syn-orch", [("board-qd-imm", "t-qd-imm")])
            eng_imm = hd.HostDriverEngine(
                scope=scope_imm,
                policy=policy_imm,
                orchestrator_resolver=hp.build_root_orchestrator_resolver(),
                clock=clock_imm.now,
            )
            self.addCleanup(eng_imm.shutdown)

            with self._enter_profile("syn-orch"):
                r_imm = eng_imm.run_boards()
            self.assertTrue(r_imm["boards"]["board-qd-imm"]["ok"], r_imm)

            clock_imm.advance(45)
            t2_imm = clock_imm.now()

            d_imm = eng_imm.drain("board-qd-imm", blocking=False)
            self.assertFalse(d_imm["deferred"])
            self.assertTrue(d_imm["released"])

            ledger_path_imm = bdir_imm / "hermes-kanban-manual" / "ledger.db"
            conn_imm = sqlite3.connect(str(ledger_path_imm))
            self.addCleanup(conn_imm.close)
            diag_imm = el.read_diagnostics(conn_imm, shard_id="kmw:board-qd-imm")
            self.assertEqual(len(diag_imm.shards), 1)
            self.assertEqual(diag_imm.shards[0].state, "quiesced")
            self.assertEqual(diag_imm.shards[0].updated_at, float(t2_imm))

    # ── Unload Fence Detector 1: unload fences in-flight tick across boards ─

    def test_unload_fences_inflight_tick_across_boards(self) -> None:
        """HostAsyncDriver.unload fences an in-flight tick across two approved boards, plus no-unload control."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        hb = _import_mod("host_board")
        ho = _import_mod("handoff")
        wd = _import_mod("watchdog")
        el = _import_mod("episode_ledger")

        served = ["default", "syn-orch", "syn-assignee"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._create_profile("syn-assignee")
        self._write_gateway_state(served)

        # Control: without unload, both approved boards deliver their stale card.
        with self.subTest(case="control_without_unload_both_deliver"):
            self._create_board("board-fc1")
            self._create_board("board-fc2")
            for b, t, tid in (
                ("board-fc1", "t-fc1", "t_fc100001"),
                ("board-fc2", "t-fc2", "t_fc200001"),
            ):
                self._insert_running_card(
                    b,
                    task_id=tid,
                    assignee="syn-assignee",
                    tenant=t,
                    run_id=1,
                    started_at=BASE_TS,
                )

            ctrl_sends: list[str] = []

            def _ctrl_sink(req):
                ctrl_sends.append(req.task_id)
                return wd.DeliveryOutcome(
                    status="accepted",
                    receipt_id=f"rcpt-{req.task_id}",
                    send_nonce=req.send_nonce,
                )

            _, scope_ctrl = self._capture_scope("syn-orch", served)
            policy_ctrl = self._make_policy(
                "syn-orch",
                [
                    ("board-fc1", "t-fc1"),
                    ("board-fc2", "t-fc2"),
                ],
            )
            eng_ctrl = hd.HostDriverEngine(
                scope=scope_ctrl,
                policy=policy_ctrl,
                orchestrator_resolver=hp.build_root_orchestrator_resolver(),
                clock=ho.SyntheticClock(BASE_TS + 1200).now,
                route_resolver=self._ok_route_resolver,
                delivery_sink=_ctrl_sink,
            )
            self.addCleanup(eng_ctrl.shutdown)

            async def _stop_after_first(_delay: float) -> None:
                raise asyncio.CancelledError

            driver_ctrl = hd.HostAsyncDriver(
                engine=eng_ctrl,
                scope=scope_ctrl,
                check_paused=lambda: False,
                sleep=_stop_after_first,
            )

            async def _run_ctrl():
                with self._enter_profile("syn-orch"):
                    task = asyncio.create_task(
                        driver_ctrl.run(_FakeAdapter(connected=True)),
                        name="kmw-runner",
                    )
                driver_ctrl.attach_task(task)
                with self.assertRaises(asyncio.CancelledError):
                    await task

            asyncio.run(_run_ctrl())
            self.assertEqual(sorted(ctrl_sends), ["t_fc100001", "t_fc200001"])

        # Unload mid-tick: pause first board delivery, call HostAsyncDriver.unload(), release.
        with self.subTest(case="unload_fences_second_board"):
            bdir_fa = self._create_board("board-fa")
            bdir_fb = self._create_board("board-fb")
            bdirs = {"board-fa": bdir_fa, "board-fb": bdir_fb}
            for b, t, tid in (
                ("board-fa", "t-fa", "t_fa000001"),
                ("board-fb", "t-fb", "t_fb000001"),
            ):
                self._insert_running_card(
                    b,
                    task_id=tid,
                    assignee="syn-assignee",
                    tenant=t,
                    run_id=1,
                    started_at=BASE_TS,
                )

            in_send = threading.Event()
            release_send = threading.Event()
            sends: list[tuple[str, str]] = []
            first_seen: dict[str, str | None] = {"slug": None, "task_id": None}
            lock_attempts: list[str] = []
            resolved_slugs: list[str] = []

            base_resolver = hp.build_root_orchestrator_resolver()

            class _SpyResolver:
                def resolve(self, slug: str):
                    resolved_slugs.append(slug)
                    return base_resolver.resolve(slug)

            def _spy_acquire_lock(slug: str, **kwargs):
                lock_attempts.append(slug)
                return hb.acquire_board_runner_lock(slug, **kwargs)

            def _pausing_sink(req):
                sends.append((req.board_identity, req.task_id))
                if first_seen["slug"] is None:
                    first_seen["slug"] = req.board_identity
                    first_seen["task_id"] = req.task_id
                    in_send.set()
                    release_send.wait(timeout=30.0)
                return wd.DeliveryOutcome(
                    status="accepted",
                    receipt_id=f"rcpt-{req.task_id}",
                    send_nonce=req.send_nonce,
                )

            _, scope = self._capture_scope("syn-orch", served)
            policy = self._make_policy(
                "syn-orch",
                [
                    ("board-fa", "t-fa"),
                    ("board-fb", "t-fb"),
                ],
            )
            eng = hd.HostDriverEngine(
                scope=scope,
                policy=policy,
                orchestrator_resolver=_SpyResolver(),
                clock=ho.SyntheticClock(BASE_TS + 1200).now,
                acquire_runner_lock=_spy_acquire_lock,
                route_resolver=self._ok_route_resolver,
                delivery_sink=_pausing_sink,
            )
            self.addCleanup(eng.shutdown)

            driver = hd.HostAsyncDriver(
                engine=eng,
                scope=scope,
                check_paused=lambda: False,
            )

            async def _run_unload():
                with self._enter_profile("syn-orch"):
                    task = asyncio.create_task(
                        driver.run(_FakeAdapter(connected=True)),
                        name="kmw-runner",
                    )
                driver.attach_task(task)

                self.assertTrue(await asyncio.to_thread(in_send.wait, 30.0))
                first_slug = first_seen["slug"]
                self.assertIn(first_slug, ("board-fa", "board-fb"))
                assert first_slug is not None
                second_slug = "board-fb" if first_slug == "board-fa" else "board-fa"

                # Call HostAsyncDriver.unload() synchronously while first delivery is paused.
                unload_res = driver.unload()
                self.assertTrue(eng.stopped)
                self.assertTrue(unload_res.get("deferred"))
                self.assertEqual(eng.held_boards, frozenset({first_slug}))

                await asyncio.sleep(0)

                # First board's runner.lock MUST remain held while drain is deferred.
                probe_busy = hb.acquire_board_runner_lock(
                    first_slug,
                    profile="syn-probe",
                    instance="probe-busy",
                    clock=lambda: BASE_TS + 1200,
                )
                if probe_busy.acquired and probe_busy.lease is not None:
                    probe_busy.lease.release()
                self.assertFalse(probe_busy.acquired)
                self.assertEqual(probe_busy.reason, "runner_contended")

                # Release the paused delivery and wait for task cancellation + worker drain.
                release_send.set()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

                released = False
                for _ in range(200):
                    if driver.drained:
                        probe_after = hb.acquire_board_runner_lock(
                            first_slug,
                            profile="syn-probe",
                            instance="probe-after",
                            clock=lambda: BASE_TS + 1200,
                        )
                        if probe_after.acquired and probe_after.lease is not None:
                            probe_after.lease.release()
                            released = True
                            break
                    await asyncio.sleep(0.01)
                self.assertTrue(released, "runner.lock was not released after drain completed")

                # No delivery for the second board; second board never resolved, locked, or held.
                self.assertEqual(sends, [(first_slug, first_seen["task_id"])])
                self.assertNotIn(second_slug, resolved_slugs)
                self.assertNotIn(second_slug, lock_attempts)
                self.assertEqual(eng.held_boards, frozenset())
                self.assertFalse((bdirs[second_slug] / "hermes-kanban-manual" / "runner.lock").exists())
                self.assertFalse((bdirs[second_slug] / "hermes-kanban-manual" / "ledger.db").exists())
                self.assertFalse((bdirs[second_slug] / "hermes-kanban-manual" / "activity.db").exists())

                # First board's shard was quiesced cleanly before lock release.
                ledger_path = bdirs[first_slug] / "hermes-kanban-manual" / "ledger.db"
                conn = sqlite3.connect(str(ledger_path))
                self.addCleanup(conn.close)
                diag = el.read_diagnostics(conn, shard_id=f"kmw:{first_slug}")
                self.assertEqual(len(diag.shards), 1)
                self.assertEqual(diag.shards[0].state, "quiesced")

            asyncio.run(_run_unload())

    # ── Unload Fence Detector 2: engine.stop() fences run_boards and _open_held_board

    def test_engine_stop_fences_run_boards_and_open_held_board(self) -> None:
        """run_boards() after engine.stop() returns engine_stopped before any reads; _open_held_board refuses when stopped; shutdown() leaves engine reusable."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        hb = _import_mod("host_board")
        hs = _import_mod("host_store")
        ho = _import_mod("handoff")

        served = ["default", "syn-orch", "syn-assignee"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._create_profile("syn-assignee")
        self._write_gateway_state(served)
        bdir = self._create_board("board-stop")
        self._insert_running_card(
            "board-stop",
            task_id="t_st000001",
            assignee="syn-assignee",
            tenant="t-stop",
            run_id=1,
            started_at=BASE_TS,
        )

        # (a) run_boards() after engine.stop() returns engine_stopped before scope/policy/list/lock/store reads.
        with self.subTest(case="run_boards_returns_engine_stopped_at_entry"):
            calls = {"scope": 0, "policy": 0, "list": 0, "lock": 0, "store": 0, "resolve": 0}
            _, scope = self._capture_scope("syn-orch", served)
            policy = self._make_policy("syn-orch", [("board-stop", "t-stop")])

            def _spy_scope(s):
                calls["scope"] += 1
                return hp.scope_ok(s)

            def _spy_policy():
                calls["policy"] += 1
                return hp.PolicyLoadResult(ok=True, policy=policy, code="ok", reason="ok")

            def _spy_list(names):
                calls["list"] += 1
                return hb.list_approved_boards(names)

            def _spy_lock(slug, **kwargs):
                calls["lock"] += 1
                return hb.acquire_board_runner_lock(slug, **kwargs)

            def _spy_store(slug, **kwargs):
                calls["store"] += 1
                return hs.open_board_store(slug, **kwargs)

            class _SpyOrchResolver:
                def resolve(self, slug: str):
                    calls["resolve"] += 1
                    return hp.build_root_orchestrator_resolver().resolve(slug)

            eng = hd.HostDriverEngine(
                scope=scope,
                policy_loader=_spy_policy,
                orchestrator_resolver=_SpyOrchResolver(),
                clock=ho.SyntheticClock(BASE_TS + 1200).now,
                list_boards=_spy_list,
                acquire_runner_lock=_spy_lock,
                open_board_store=_spy_store,
                scope_checker=_spy_scope,
            )
            self.addCleanup(eng.shutdown)

            self.assertFalse(eng.stopped)
            eng.stop()
            self.assertTrue(eng.stopped)

            with self._enter_profile("syn-orch"):
                res = eng.run_boards()

            self.assertFalse(res["ok"])
            self.assertEqual(res["reason"], "engine_stopped")
            self.assertEqual(res["owner"], "syn-orch")
            self.assertEqual(res["boards"], {})
            self.assertEqual(calls, {"scope": 0, "policy": 0, "list": 0, "lock": 0, "store": 0, "resolve": 0})
            self.assertFalse((bdir / "hermes-kanban-manual" / "runner.lock").exists())
            self.assertFalse((bdir / "hermes-kanban-manual" / "ledger.db").exists())

        # (b) stop() triggered mid-Phase-1 before _open_held_board -> returns engine_stopped without acquiring lock or opening store.
        with self.subTest(case="open_held_board_refuses_when_stopped"):
            mid_calls = {"lock": 0, "store": 0}
            _, scope_mid = self._capture_scope("syn-orch", served)
            policy_mid = self._make_policy("syn-orch", [("board-stop", "t-stop")])
            base_res = hp.build_root_orchestrator_resolver()
            eng_ref: list[object] = []

            class _StoppingResolver:
                def resolve(self, slug: str):
                    r = base_res.resolve(slug)
                    eng_ref[0].stop()
                    return r

            def _spy_lock_mid(slug, **kwargs):
                mid_calls["lock"] += 1
                return hb.acquire_board_runner_lock(slug, **kwargs)

            def _spy_store_mid(slug, **kwargs):
                mid_calls["store"] += 1
                return hs.open_board_store(slug, **kwargs)

            eng_mid = hd.HostDriverEngine(
                scope=scope_mid,
                policy=policy_mid,
                orchestrator_resolver=_StoppingResolver(),
                clock=ho.SyntheticClock(BASE_TS + 1200).now,
                acquire_runner_lock=_spy_lock_mid,
                open_board_store=_spy_store_mid,
            )
            eng_ref.append(eng_mid)
            self.addCleanup(eng_mid.shutdown)

            with self._enter_profile("syn-orch"):
                res_mid = eng_mid.run_boards()

            self.assertEqual(res_mid["boards"]["board-stop"]["reason"], "engine_stopped")
            self.assertFalse(res_mid["boards"]["board-stop"]["held"])
            self.assertEqual(mid_calls, {"lock": 0, "store": 0})
            self.assertEqual(eng_mid.held_boards, frozenset())
            self.assertFalse((bdir / "hermes-kanban-manual" / "runner.lock").exists())

        # (c) shutdown() without stop() preserves engine reuse semantics.
        with self.subTest(case="shutdown_without_stop_preserves_reuse"):
            _, scope_reuse = self._capture_scope("syn-orch", served)
            policy_reuse = self._make_policy("syn-orch", [("board-stop", "t-stop")])
            eng_reuse = hd.HostDriverEngine(
                scope=scope_reuse,
                policy=policy_reuse,
                orchestrator_resolver=hp.build_root_orchestrator_resolver(),
                clock=ho.SyntheticClock(BASE_TS + 1200).now,
            )
            self.addCleanup(eng_reuse.shutdown)

            eng_reuse.shutdown()
            self.assertFalse(eng_reuse.stopped)
            with self._enter_profile("syn-orch"):
                res_reuse = eng_reuse.run_boards()
            self.assertTrue(res_reuse["ok"], res_reuse)
            self.assertTrue(res_reuse["boards"]["board-stop"]["ok"], res_reuse)

    # ── Scope Refusal Detector: wire_host_driver register-time scope refusal WARNING

    def test_wire_host_driver_scope_refusal_logs_warning(self) -> None:
        """wire_host_driver logs register-time scope refusal at WARNING with reason and owner only."""
        hd = _import_mod("host_driver")

        served = ["default", "syn-orch"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._write_gateway_state(served)

        policy_data = {
            "version": 2,
            "boards": [
                {
                    "board": "board-sr",
                    "tenant": "t-sr",
                    "activity_tools": True,
                }
            ],
            "self_delivery": {
                "origin": {"platform": "syn", "chat_id": "chat-syn-orch-secret-origin"},
            },
        }
        ctx = _FakeHostRegisterContext(
            owner_profile="syn-orch",
            served_profiles=served,
            policy_data=policy_data,
        )

        with self._enter_profile("syn-orch"), patch.dict(
            os.environ,
            {"HERMES_PLUGIN_HOST_PROCESS": "1"},
            clear=False,
        ):
            with self.assertLogs(hd.__name__, level="WARNING") as cm:
                reg = hd.wire_host_driver(ctx)

        self.assertFalse(reg.registered)
        self.assertEqual(reg.reason, "scope_isolation_host")
        self.assertEqual(reg.owner, "syn-orch")
        self.assertEqual(ctx.platform_handlers, [])
        self.assertEqual(ctx.unload_callbacks, [])
        self.assertTrue(
            any("scope_isolation_host" in m and "syn-orch" in m for m in cm.output),
            cm.output,
        )
        self.assertFalse(
            any("chat-syn-orch-secret-origin" in m for m in cm.output),
            cm.output,
        )

    # ── Atomic Stop Fence Detector: atomic stop fence with _held_boards assignment

    def test_unload_race_between_recheck_and_held_assignment_is_fenced(self) -> None:
        """Unload racing between post-construction re-check and _held_boards assignment is fenced atomically."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        hb = _import_mod("host_board")
        ho = _import_mod("handoff")
        wd = _import_mod("watchdog")

        served = ["default", "syn-orch", "syn-assignee"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._create_profile("syn-assignee")
        self._write_gateway_state(served)

        # (a) Race between post-construction stop re-check and _held_boards assignment.
        with self.subTest(case="unload_races_between_recheck_and_held_assignment"):
            self._create_board("board-asf")
            self._insert_running_card(
                "board-asf",
                task_id="t_1a000001",
                assignee="syn-assignee",
                tenant="t-asf",
                run_id=1,
                started_at=BASE_TS,
            )

            sends: list[tuple[str, bool]] = []
            hook_fired = threading.Event()
            unload_entered = threading.Event()
            unload_done = threading.Event()
            unload_res_box: list[object] = []
            window_done_box: list[bool] = []

            def _sink(req):
                sends.append((req.task_id, unload_done.is_set()))
                return wd.DeliveryOutcome(
                    status="accepted",
                    receipt_id=f"rcpt-{req.task_id}",
                    send_nonce=req.send_nonce,
                )

            _, scope = self._capture_scope("syn-orch", served)
            policy = self._make_policy("syn-orch", [("board-asf", "t-asf")])
            eng = hd.HostDriverEngine(
                scope=scope,
                policy=policy,
                orchestrator_resolver=hp.build_root_orchestrator_resolver(),
                clock=ho.SyntheticClock(BASE_TS + 1200).now,
                route_resolver=self._ok_route_resolver,
                delivery_sink=_sink,
            )
            self.addCleanup(eng.shutdown)

            driver = hd.HostAsyncDriver(
                engine=eng,
                scope=scope,
                check_paused=lambda: False,
            )

            async def _run_race() -> None:
                loop = asyncio.get_running_loop()

                def _trigger_unload() -> None:
                    unload_entered.set()
                    try:
                        unload_res_box.append(driver.unload())
                    finally:
                        unload_done.set()

                class _HookedHeldBoards(dict):
                    def __init__(self) -> None:
                        super().__init__()
                        self._armed = True

                    def __setitem__(self, key, value) -> None:
                        if self._armed:
                            self._armed = False
                            hook_fired.set()
                            loop.call_soon_threadsafe(_trigger_unload)
                            window_done_box.append(unload_done.wait(timeout=0.5))
                        super().__setitem__(key, value)

                eng._held_boards = _HookedHeldBoards()

                with self._enter_profile("syn-orch"):
                    task = asyncio.create_task(
                        driver.run(_FakeAdapter(connected=True)),
                        name="kmw-runner",
                    )
                driver.attach_task(task)

                self.assertTrue(await asyncio.to_thread(hook_fired.wait, 30.0))
                self.assertTrue(await asyncio.to_thread(unload_done.wait, 30.0))
                try:
                    await task
                except asyncio.CancelledError:
                    pass

                worker_done = await asyncio.to_thread(
                    driver._tick_lock.acquire, True, 30.0
                )
                self.assertTrue(worker_done, "worker thread did not finish within timeout")
                driver._tick_lock.release()

            asyncio.run(_run_race())

            self.assertTrue(unload_entered.is_set())
            self.assertTrue(driver.drained)
            post_unload_sends = [tid for tid, after_unload in sends if after_unload]
            self.assertEqual(
                post_unload_sends,
                [],
                f"unexpected post-unload delivery: sends={sends}, held={eng.held_boards}",
            )
            self.assertEqual(
                sends,
                [],
                f"unexpected delivery during unload race: sends={sends}, held={eng.held_boards}",
            )
            self.assertEqual(eng.held_boards, frozenset())
            probe = hb.acquire_board_runner_lock(
                "board-asf",
                profile="syn-probe",
                instance="probe-asf-after",
                clock=lambda: BASE_TS + 1200,
            )
            if probe.acquired and probe.lease is not None:
                probe.lease.release()
            self.assertTrue(
                probe.acquired,
                f"runner.lock not acquirable after drain: {probe}",
            )
            self.assertEqual(window_done_box, [False])

        # (b) Unload completes during _open_held_board construction before post-recheck.
        with self.subTest(case="unload_during_construction_before_post_recheck"):
            self._create_board("board-asf-post")
            self._insert_running_card(
                "board-asf-post",
                task_id="t_1a000002",
                assignee="syn-assignee",
                tenant="t-asf-post",
                run_id=1,
                started_at=BASE_TS,
            )

            post_sends: list[tuple[str, bool]] = []
            post_hook_fired = threading.Event()
            post_unload_done = threading.Event()
            loop_ref: list[asyncio.AbstractEventLoop] = []

            def _post_sink(req):
                post_sends.append((req.task_id, post_unload_done.is_set()))
                return wd.DeliveryOutcome(
                    status="accepted",
                    receipt_id=f"rcpt-{req.task_id}",
                    send_nonce=req.send_nonce,
                )

            _, scope_post = self._capture_scope("syn-orch", served)
            policy_post = self._make_policy(
                "syn-orch", [("board-asf-post", "t-asf-post")]
            )
            driver_post_ref: list[object] = []

            def _trigger_post_unload() -> None:
                try:
                    driver_post_ref[0].unload()
                finally:
                    post_unload_done.set()

            def _hooked_coord_factory(*args, **kwargs):
                if not post_hook_fired.is_set():
                    post_hook_fired.set()
                    loop_ref[0].call_soon_threadsafe(_trigger_post_unload)
                    post_unload_done.wait(timeout=30.0)
                return wd.H1Coordinator(*args, **kwargs)

            eng_post = hd.HostDriverEngine(
                scope=scope_post,
                policy=policy_post,
                orchestrator_resolver=hp.build_root_orchestrator_resolver(),
                clock=ho.SyntheticClock(BASE_TS + 1200).now,
                route_resolver=self._ok_route_resolver,
                delivery_sink=_post_sink,
                coordinator_factory=_hooked_coord_factory,
            )
            self.addCleanup(eng_post.shutdown)

            driver_post = hd.HostAsyncDriver(
                engine=eng_post,
                scope=scope_post,
                check_paused=lambda: False,
            )
            driver_post_ref.append(driver_post)

            async def _run_post_race() -> None:
                loop_ref.append(asyncio.get_running_loop())
                with self._enter_profile("syn-orch"):
                    task = asyncio.create_task(
                        driver_post.run(_FakeAdapter(connected=True)),
                        name="kmw-runner",
                    )
                driver_post.attach_task(task)

                self.assertTrue(await asyncio.to_thread(post_hook_fired.wait, 30.0))
                self.assertTrue(await asyncio.to_thread(post_unload_done.wait, 30.0))
                try:
                    await task
                except asyncio.CancelledError:
                    pass

                worker_done = await asyncio.to_thread(
                    driver_post._tick_lock.acquire, True, 30.0
                )
                self.assertTrue(worker_done, "worker thread did not finish within timeout")
                driver_post._tick_lock.release()

            asyncio.run(_run_post_race())

            self.assertTrue(driver_post.drained)
            self.assertEqual(post_sends, [])
            self.assertEqual(eng_post.held_boards, frozenset())
            probe_post = hb.acquire_board_runner_lock(
                "board-asf-post",
                profile="syn-probe",
                instance="probe-asf-post-after",
                clock=lambda: BASE_TS + 1200,
            )
            if probe_post.acquired and probe_post.lease is not None:
                probe_post.lease.release()
            self.assertTrue(
                probe_post.acquired,
                f"runner.lock not acquirable after post-recheck fence: {probe_post}",
            )

    # ── Register Deferral Detector: register-time (3) deferred on present record

    def test_e_s6_3_register_defers_served_check_with_present_stale_record(self) -> None:
        """Present gateway_state.json lacking owner at register -> registered (1 handler + 1 unload); first tick skipped scope_owner_not_served (0 run_boards); republished with owner -> next tick runs."""
        pkg = _load_package()
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")

        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._create_profile("syn-other")
        # Present stale gateway_state.json that LACKS syn-orch at register time!
        self._write_gateway_state(["default", "syn-other"])

        policy_data = {
            "version": 2,
            "boards": [
                {
                    "board": "board-dfrd",
                    "tenant": "t-dfrd",
                    "activity_tools": True,
                }
            ],
            "self_delivery": {
                "origin": {"platform": "syn", "chat_id": "chat-syn-orch"},
            },
        }
        ctx = _FakeHostRegisterContext(
            owner_profile="syn-orch",
            served_profiles=["default", "syn-other"],
            policy_data=policy_data,
        )

        # Verify load_policy default preserves current refusal, while additive read_status=lambda: None defers (3).
        with self._enter_profile("syn-orch"):
            scope = hp.PluginScope.capture_at_register(ctx)
            pol_default = hp.load_policy(scope, at_register=True, check_session=False)
            self.assertFalse(pol_default.ok)
            self.assertEqual(pol_default.reason, "scope_owner_not_served")
            pol_deferred = hp.load_policy(
                scope,
                at_register=True,
                check_session=False,
                read_status=lambda: None,
            )
            self.assertTrue(pol_deferred.ok, pol_deferred)

        # Register while gateway_state.json is PRESENT and lacks syn-orch.
        sleep_fn_box: dict[str, object] = {"fn": None}

        async def _sleep_proxy(delay: float) -> None:
            fn = sleep_fn_box["fn"]
            assert callable(fn)
            await fn(delay)

        with patch.object(hd.asyncio, "sleep", side_effect=_sleep_proxy):
            with self._enter_profile("syn-orch"):
                pkg.register(ctx)

        self.assertEqual(len(ctx.platform_handlers), 1)
        self.assertEqual(len(ctx.unload_callbacks), 1)
        _, factory = ctx.platform_handlers[0]
        host_unload = ctx.unload_callbacks[0]

        run_boards_calls = 0

        def _spy_run_boards(_self_eng):
            nonlocal run_boards_calls
            run_boards_calls += 1
            return {"ok": True, "reason": "ok", "boards": {}}

        async def _scenario() -> None:
            tick1_done = asyncio.Event()
            proceed_tick2 = asyncio.Event()
            tick2_done = asyncio.Event()
            stop_gate = asyncio.Event()
            sleep_count = 0

            async def _controlled_sleep(_delay: float) -> None:
                nonlocal sleep_count
                sleep_count += 1
                if sleep_count == 1:
                    tick1_done.set()
                    await proceed_tick2.wait()
                else:
                    tick2_done.set()
                    await stop_gate.wait()

            sleep_fn_box["fn"] = _controlled_sleep

            with patch.object(
                hd.HostDriverEngine,
                "run_boards",
                autospec=True,
                side_effect=_spy_run_boards,
            ):
                with self._enter_profile("syn-orch"):
                    factory(None, _FakeAdapter(connected=True))

                self.assertEqual(len(ctx.spawned_tasks), 1)
                self.assertEqual(ctx.spawned_tasks[0][0], "kmw-runner")

                # First tick runs under stale gateway_state.json -> skipped with scope_owner_not_served, 0 run_boards.
                with self.assertLogs(hd.__name__, level="WARNING") as cm_skip:
                    await asyncio.wait_for(tick1_done.wait(), timeout=10.0)
                self.assertTrue(
                    any("scope_owner_not_served" in m for m in cm_skip.output),
                    cm_skip.output,
                )
                self.assertEqual(run_boards_calls, 0)

                # Republish gateway_state.json WITH syn-orch -> next tick runs run_boards!
                self._write_gateway_state(["default", "syn-orch", "syn-other"])
                proceed_tick2.set()
                await asyncio.wait_for(tick2_done.wait(), timeout=10.0)
                self.assertGreaterEqual(run_boards_calls, 1)

                host_unload()
                try:
                    await ctx.spawned_tasks[0][1]
                except asyncio.CancelledError:
                    pass

        asyncio.run(_scenario())

    # ── Unload Race Logging Detector: race returns engine_stopped, no ERROR log

    def test_s5b3_n3_r1a_race_returns_engine_stopped_without_error_log(self) -> None:
        """Unload-vs-assignment race scenario has no ERROR record with exc_info and board reason is engine_stopped."""
        import logging

        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")
        hb = _import_mod("host_board")
        ho = _import_mod("handoff")
        wd = _import_mod("watchdog")

        served = ["default", "syn-orch", "syn-assignee"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-orch")
        self._create_profile("syn-assignee")
        self._write_gateway_state(served)
        self._create_board("board-asf-lg")
        self._insert_running_card(
            "board-asf-lg",
            task_id="t_syn00001",
            assignee="syn-assignee",
            tenant="t-asf-lg",
            run_id=1,
            started_at=BASE_TS,
        )

        sends: list[str] = []
        hook_fired = threading.Event()
        unload_done = threading.Event()
        run_boards_results: list[dict] = []

        def _sink(req):
            sends.append(req.task_id)
            return wd.DeliveryOutcome(
                status="accepted",
                receipt_id=f"rcpt-{req.task_id}",
                send_nonce=req.send_nonce,
            )

        def _waiting_snap_factory(slug: str):
            base = hb.make_snapshot_provider(slug)

            def _prov():
                # Ensure unload has finished closing state.board_store before the post-snapshot check.
                if hook_fired.is_set():
                    unload_done.wait(timeout=30.0)
                return base()

            return _prov

        _, scope = self._capture_scope("syn-orch", served)
        policy = self._make_policy("syn-orch", [("board-asf-lg", "t-asf-lg")])
        eng = hd.HostDriverEngine(
            scope=scope,
            policy=policy,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=ho.SyntheticClock(BASE_TS + 1200).now,
            snapshot_provider_factory=_waiting_snap_factory,
            route_resolver=self._ok_route_resolver,
            delivery_sink=_sink,
        )
        self.addCleanup(eng.shutdown)

        orig_run_boards = eng.run_boards

        def _capturing_run_boards():
            res = orig_run_boards()
            run_boards_results.append(res)
            return res

        eng.run_boards = _capturing_run_boards

        driver = hd.HostAsyncDriver(
            engine=eng,
            scope=scope,
            check_paused=lambda: False,
        )

        error_records_with_exc: list[logging.LogRecord] = []

        class _ErrCapture(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                if record.levelno >= logging.ERROR and record.exc_info is not None:
                    error_records_with_exc.append(record)

        drv_logger = logging.getLogger(hd.__name__)
        err_handler = _ErrCapture()
        drv_logger.addHandler(err_handler)
        self.addCleanup(drv_logger.removeHandler, err_handler)

        async def _run_race() -> None:
            loop = asyncio.get_running_loop()

            def _trigger_unload() -> None:
                try:
                    driver.unload()
                finally:
                    unload_done.set()

            class _HookedHeldBoards(dict):
                def __init__(self) -> None:
                    super().__init__()
                    self._armed = True

                def __setitem__(self, key, value) -> None:
                    if self._armed:
                        self._armed = False
                        hook_fired.set()
                        loop.call_soon_threadsafe(_trigger_unload)
                        unload_done.wait(timeout=0.5)
                    super().__setitem__(key, value)

            eng._held_boards = _HookedHeldBoards()

            with self._enter_profile("syn-orch"):
                task = asyncio.create_task(
                    driver.run(_FakeAdapter(connected=True)),
                    name="kmw-runner",
                )
            driver.attach_task(task)

            self.assertTrue(await asyncio.to_thread(hook_fired.wait, 30.0))
            self.assertTrue(await asyncio.to_thread(unload_done.wait, 30.0))
            try:
                await task
            except asyncio.CancelledError:
                pass

            worker_done = await asyncio.to_thread(driver._tick_lock.acquire, True, 30.0)
            self.assertTrue(worker_done, "worker thread did not finish within timeout")
            driver._tick_lock.release()

        asyncio.run(_run_race())

        self.assertEqual(
            error_records_with_exc,
            [],
            f"Unexpected ERROR record(s) with exc_info: {[r.getMessage() for r in error_records_with_exc]}",
        )
        self.assertEqual(len(run_boards_results), 1)
        b_res = run_boards_results[0]["boards"]["board-asf-lg"]
        self.assertFalse(b_res["ok"])
        self.assertEqual(b_res["code"], "engine_stopped")
        self.assertEqual(b_res["reason"], "engine_stopped")
        self.assertEqual(sends, [])
        self.assertTrue(driver.drained)
        self.assertEqual(eng.held_boards, frozenset())

    # ── Delivery Wiring Detector: delivery hooks + scan-status deliveries ───

    def test_e_s6_1_item_6_wire_host_driver_wires_delivery_hooks_and_scan_status_deliveries(self) -> None:
        """wire_host_driver wires HostDelivery, registers pre/post_llm_call only when driver wired, connects stop predicate, and writes sanitized deliveries to scan-status.json."""
        from hermes_cli import lifecycle, plugins as hplugins
        from hermes_cli.plugins_manifest import PluginManifest

        hd = _import_mod("host_driver")
        hd_deliv = _import_mod("host_delivery")
        ho = _import_mod("handoff")

        served = ["default", "syn-orch", "syn-worker", "syn-assignee"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-assignee")
        self._write_config(
            "syn-orch",
            "\n".join(
                [
                    "plugins:",
                    "  isolation: in_process",
                    "  entries:",
                    "    hermes-kanban-manual:",
                    "      allow_gateway_injection: false",
                    "      settings:",
                    "        policy:",
                    "          version: 2",
                    "          boards:",
                    "            - board: board-wire-dv",
                    "              tenant: t-wire-dv",
                    "              activity_tools: true",
                    "          self_delivery:",
                    "            origin:",
                    "              platform: syn",
                    "              chat_id: chat-syn-orch",
                    "kanban:",
                    "  dispatch_in_gateway: false",
                    "  reconcile_orphans: false",
                ]
            )
            + "\n",
        )
        self._write_config(
            "syn-worker",
            "\n".join(
                [
                    "plugins:",
                    "  isolation: in_process",
                    "  entries:",
                    "    hermes-kanban-manual:",
                    "      settings:",
                    "        policy:",
                    "          version: 2",
                    "          boards:",
                    "            - board: board-wire-dv",
                    "              tenant: t-wire-dv",
                    "              activity_tools: true",
                    "kanban:",
                    "  dispatch_in_gateway: false",
                    "  reconcile_orphans: false",
                ]
            )
            + "\n",
        )
        self._write_gateway_state(served)
        bdir = self._create_board("board-wire-dv")
        self._insert_running_card(
            "board-wire-dv",
            task_id="t_61000001",
            assignee="syn-assignee",
            tenant="t-wire-dv",
            run_id=1,
            started_at=BASE_TS,
        )

        marker = object()
        hplugins.publish_gateway_message_host(marker, lambda **kw: False)
        self.addCleanup(hplugins.clear_published_gateway_message_host, marker)

        manifest = PluginManifest(
            name="hermes-kanban-manual",
            version="0.1.0",
            source="user",
            path=str(REPO_ROOT),
        )

        # (a) No self_delivery -> no driver wired, NO pre_llm_call/post_llm_call hooks registered.
        with self._enter_profile("syn-worker"):
            mgr_w = hplugins.get_plugin_manager()
            mgr_w._discovered = True
            mgr_w._sweep_finished = True
            ctx_w = hplugins.PluginContext(manifest, mgr_w)
            reg_w = hd.wire_host_driver(ctx_w)
            self.assertFalse(reg_w.registered)
            self.assertFalse(lifecycle.has_hook("pre_llm_call"))
            self.assertFalse(lifecycle.has_hook("post_llm_call"))

        # (b) With self_delivery -> driver wired, HostDelivery constructed & wired, hooks registered,
        #     stop predicate connected, and scan-status.json records deliveries without nonce/loc/receipt.
        with self._enter_profile("syn-orch"):
            mgr_o = hplugins.get_plugin_manager()
            mgr_o._discovered = True
            mgr_o._sweep_finished = True
            ctx_o = hplugins.PluginContext(manifest, mgr_o)
            reg_o = hd.wire_host_driver(ctx_o)

            self.assertTrue(reg_o.registered, reg_o)
            self.assertIsNotNone(reg_o.driver)
            self.assertIsNotNone(reg_o.delivery)
            assert reg_o.driver is not None and reg_o.delivery is not None
            self.assertIsInstance(reg_o.delivery, hd_deliv.HostDelivery)
            self.assertTrue(lifecycle.has_hook("pre_llm_call"))
            self.assertTrue(lifecycle.has_hook("post_llm_call"))

            eng = reg_o.driver._engine
            self.addCleanup(eng.shutdown)
            self.assertEqual(eng._route_resolver, reg_o.delivery.resolve_route)
            self.assertEqual(eng._delivery_sink, reg_o.delivery.deliver)
            self.assertFalse(reg_o.delivery._is_stopped())

            # Run a real tick using wired engine + delivery (consent is false -> proven non-send, 0 injects).
            eng._clock = ho.SyntheticClock(BASE_TS + 1200).now
            tick_res = eng.run_boards()
            self.assertTrue(tick_res["boards"]["board-wire-dv"]["ok"], tick_res)

            status_path = bdir / "hermes-kanban-manual" / "scan-status.json"
            self.assertTrue(status_path.exists())
            status_raw = status_path.read_text(encoding="utf-8")
            status = json.loads(status_raw)
            self.assertIn("deliveries", status)
            self.assertEqual(len(status["deliveries"]), 1)
            drec = status["deliveries"][0]
            self.assertEqual(drec["kind"], "stale_card")
            self.assertEqual(drec["board"], "board-wire-dv")
            self.assertEqual(drec["task"], "t_61000001")
            self.assertEqual(drec["run"], 1)
            self.assertEqual(drec["target"], "syn-orch")
            self.assertEqual(drec["status"], "route_unavailable")
            self.assertEqual(drec["reason"], "gateway_injection_not_consented")
            self.assertIn("episode_key", drec)
            for secret_key in ("nonce", "send_nonce", "loc", "receipt", "receipt_id"):
                self.assertNotIn(secret_key, drec)

            # Unload flips engine stop fence -> delivery stop predicate sees stopped == True.
            assert reg_o.unload is not None
            reg_o.unload()
            self.assertTrue(reg_o.delivery._is_stopped())

    # ── Watchdog Seam Detector: OfflineH1Runtime per-call resolvers ────────

    def test_s6b_offline_h1_runtime_scoped_service_and_inspection_seam(self) -> None:
        """OfflineH1Runtime resolves service & inspection per (board, task_id, run_id) while preserving fixed-service defaults."""
        import inspect

        ho = _import_mod("handoff")
        wd = _import_mod("watchdog")

        params = inspect.signature(wd.OfflineH1Runtime.__init__).parameters
        self.assertIn("scoped_service_resolver", params)
        self.assertIn("scoped_inspection_resolver", params)
        self.assertTrue(callable(getattr(wd.OfflineH1Runtime, "resolve_service_for", None)))
        self.assertTrue(callable(getattr(wd.OfflineH1Runtime, "resolve_inspection_for", None)))

        clock = ho.SyntheticClock(BASE_TS + 100)
        store_a = ho.SQLiteHandoffStore(str(self._root / "seam_a.db"))
        self.addCleanup(store_a.close)
        store_b = ho.SQLiteHandoffStore(str(self._root / "seam_b.db"))
        self.addCleanup(store_b.close)

        store_a.seed_task(
            board_id="board-seam-a",
            tenant_id="t-seam-a",
            task_id="t_aa110001",
            current_manual_run_id=1,
            owner_id="syn-owner",
            status="running",
            claim_token="manual:syn-owner",
            eligible_recipients=("syn-recip",),
        )
        store_b.seed_task(
            board_id="board-seam-b",
            tenant_id="t-seam-b",
            task_id="t_bb220002",
            current_manual_run_id=2,
            owner_id="syn-owner",
            status="running",
            claim_token="manual:syn-owner",
            eligible_recipients=("syn-recip",),
        )
        svc_a = ho.OfflineHandoffService(store_a, clock)
        svc_b = ho.OfflineHandoffService(store_b, clock)

        services_by_board = {"board-seam-a": svc_a, "board-seam-b": svc_b}
        tenants_by_board = {"board-seam-a": "t-seam-a", "board-seam-b": "t-seam-b"}
        active_actor = ["syn-owner"]
        service_calls: list[tuple[str, str, int]] = []
        insp_calls: list[tuple[str, str, int]] = []
        slots: dict[tuple[str, str, int], object] = {}

        def _scoped_principal(board: str, task_id: str, run_id: int):
            tenant = tenants_by_board.get(board)
            if tenant is None:
                return None
            actor = active_actor[0]
            return ho.PrincipalContext(
                principal_id=actor,
                scope=ho.Scope(board, tenant, task_id, run_id),
            )

        def _scoped_service(board: str, task_id: str, run_id: int):
            service_calls.append((board, task_id, run_id))
            return services_by_board.get(board)

        def _scoped_inspection(board: str, task_id: str, run_id: int):
            insp_calls.append((board, task_id, run_id))
            return slots.pop((board, task_id, run_id), None)

        # (1) Per-call service + inspection binding without fixed service / 0-arg inspection_resolver.
        rt = wd.OfflineH1Runtime(
            scoped_service_resolver=_scoped_service,
            scoped_principal_resolver=_scoped_principal,
            scoped_inspection_resolver=_scoped_inspection,
        )
        self.assertTrue(rt.has_inspection_binding)
        coord = wd.H1Coordinator(offline_runtime=rt)

        # Progress on board B writes to svc_b only.
        prog_b = json.loads(
            coord.handle_progress(
                {"board": "board-seam-b", "task_id": "t_bb220002", "run_id": 2, "evidence": "b-step-1"}
            )
        )
        self.assertTrue(prog_b["ok"], prog_b)
        self.assertEqual(prog_b["progress"]["progress_seq"], 1)
        self.assertEqual(service_calls[-1], ("board-seam-b", "t_bb220002", 2))
        self.assertEqual(
            store_a.get_task_snapshot(
                board_id="board-seam-a", tenant_id="t-seam-a", task_id="t_aa110001"
            ).progress_seq,
            0,
        )
        self.assertEqual(
            store_b.get_task_snapshot(
                board_id="board-seam-b", tenant_id="t-seam-b", task_id="t_bb220002"
            ).progress_seq,
            1,
        )

        # Handoff + ACK on board A write to svc_a only.
        hoff_a = json.loads(
            coord.handle_handoff(
                {
                    "board": "board-seam-a",
                    "task_id": "t_aa110001",
                    "run_id": 1,
                    "request_id": "req-seam-a1",
                    "recipient": "syn-recip",
                    "report": "intermediate",
                    "summary": "seam handoff",
                    "completed": "step 1",
                    "remaining": "step 2",
                    "next_action": "ack",
                }
            )
        )
        self.assertTrue(hoff_a["ok"], hoff_a)
        hid = hoff_a["persistence"]["handoff_id"]
        active_actor[0] = "syn-recip"
        ack_a = json.loads(
            coord.handle_ack(
                {"board": "board-seam-a", "task_id": "t_aa110001", "run_id": 1, "handoff_id": hid}
            )
        )
        self.assertTrue(ack_a["ok"], ack_a)
        self.assertTrue(ack_a["ack"]["acked"])
        active_actor[0] = "syn-owner"

        # Scoped inspection: slot minted for board A is not consumed by board B, then succeeds once for board A.
        owner_ctx_a = ho.PrincipalContext(
            principal_id="syn-owner",
            scope=ho.Scope("board-seam-a", "t-seam-a", "t_aa110001", 1),
        )
        slots[("board-seam-a", "t_aa110001", 1)] = svc_a.inspect_task_for_heartbeat(
            owner_ctx_a, summary="seam-insp-a"
        )
        hb_b = json.loads(
            coord.handle_manual_heartbeat(
                {"board": "board-seam-b", "task_id": "t_bb220002", "run_id": 2, "note": "wrong-board"}
            )
        )
        self.assertFalse(hb_b["ok"])
        self.assertEqual(hb_b["code"], "validation_error")
        self.assertEqual(insp_calls[-1], ("board-seam-b", "t_bb220002", 2))
        self.assertIn(("board-seam-a", "t_aa110001", 1), slots)

        hb_a1 = json.loads(
            coord.handle_manual_heartbeat(
                {"board": "board-seam-a", "task_id": "t_aa110001", "run_id": 1, "note": "checked"}
            )
        )
        self.assertTrue(hb_a1["ok"], hb_a1)
        self.assertTrue(hb_a1["heartbeat"]["recorded"])
        self.assertFalse(hb_a1["heartbeat"]["advances_progress"])
        self.assertFalse(hb_a1["heartbeat"]["implies_ack"])
        self.assertFalse(hb_a1["heartbeat"]["renews_ttl"])

        hb_a2 = json.loads(
            coord.handle_manual_heartbeat(
                {"board": "board-seam-a", "task_id": "t_aa110001", "run_id": 1, "note": "second"}
            )
        )
        self.assertFalse(hb_a2["ok"])
        self.assertEqual(hb_a2["code"], "validation_error")

        # (2) Missing service from scoped_service_resolver -> unqualified_binding.
        rt_none_svc = wd.OfflineH1Runtime(
            scoped_service_resolver=lambda b, t, r: None,
            scoped_principal_resolver=_scoped_principal,
        )
        coord_none_svc = wd.H1Coordinator(offline_runtime=rt_none_svc)
        no_svc_res = json.loads(
            coord_none_svc.handle_progress(
                {"board": "board-seam-a", "task_id": "t_aa110001", "run_id": 1, "evidence": "none"}
            )
        )
        self.assertFalse(no_svc_res["ok"])
        self.assertEqual(no_svc_res["code"], "unqualified_binding")

        # (3) No inspection resolver -> has_inspection_binding is False -> heartbeat unqualified_binding.
        rt_no_insp = wd.OfflineH1Runtime(
            scoped_service_resolver=_scoped_service,
            scoped_principal_resolver=_scoped_principal,
        )
        self.assertFalse(rt_no_insp.has_inspection_binding)
        coord_no_insp = wd.H1Coordinator(offline_runtime=rt_no_insp)
        hb_unb = json.loads(
            coord_no_insp.handle_manual_heartbeat(
                {"board": "board-seam-a", "task_id": "t_aa110001", "run_id": 1, "note": "no-insp"}
            )
        )
        self.assertFalse(hb_unb["ok"])
        self.assertEqual(hb_unb["code"], "unqualified_binding")

        # (4) Defaults unchanged (fixed service + 0-arg inspection_resolver + TypeError when neither service nor resolver).
        with self.assertRaises(TypeError):
            wd.OfflineH1Runtime(principal_resolver=lambda: owner_ctx_a)
        insp_fx = [svc_a.inspect_task_for_heartbeat(owner_ctx_a, summary="fx-default")]
        rt_fx = wd.OfflineH1Runtime(
            service=svc_a,
            principal_resolver=lambda: owner_ctx_a,
            inspection_resolver=lambda: insp_fx.pop() if insp_fx else None,
        )
        self.assertIs(rt_fx.service, svc_a)
        self.assertTrue(rt_fx.has_inspection_binding)
        coord_fx = wd.H1Coordinator(offline_runtime=rt_fx)
        hb_fx = json.loads(
            coord_fx.handle_manual_heartbeat(
                {"board": "board-seam-a", "task_id": "t_aa110001", "run_id": 1, "note": "fx-ok"}
            )
        )
        self.assertTrue(hb_fx["ok"], hb_fx)

    # ── Production Register Detector (a): pkg.register tool binding + negatives

    def test_s6b_a_production_register_tool_binding_and_negative_controls(self) -> None:
        """pkg.register binds H1 tools for valid policy + scope_ok; covers absent/invalid/wiring-error/non-driver/negative-scope controls."""
        from gateway import session_context
        from hermes_cli import lifecycle, plugins as hplugins
        from hermes_cli.plugins_manifest import PluginManifest

        pkg = _load_package()
        hd = _import_mod("host_driver")
        hd_deliv = _import_mod("host_delivery")
        hs = _import_mod("host_store")

        served = ["default", "syn-orch", "syn-worker", "syn-recip", "syn-absent", "syn-invalid", "syn-other"]
        self._create_profile("default", orchestrator_profile="syn-orch")
        self._create_profile("syn-other")
        self._write_config(
            "syn-orch",
            "\n".join(
                [
                    "plugins:",
                    "  isolation: in_process",
                    "  entries:",
                    "    hermes-kanban-manual:",
                    "      allow_gateway_injection: true",
                    "      settings:",
                    "        policy:",
                    "          version: 2",
                    "          boards:",
                    "            - board: board-reg-a",
                    "              tenant: t-reg-a",
                    "              activity_tools: true",
                    "          self_delivery:",
                    "            origin:",
                    "              platform: syn",
                    "              chat_id: chat-syn-orch",
                    "kanban:",
                    "  dispatch_in_gateway: false",
                    "  reconcile_orphans: false",
                ]
            )
            + "\n",
        )
        self._write_config(
            "syn-worker",
            "\n".join(
                [
                    "plugins:",
                    "  isolation: in_process",
                    "  entries:",
                    "    hermes-kanban-manual:",
                    "      settings:",
                    "        policy:",
                    "          version: 2",
                    "          boards:",
                    "            - board: board-reg-a",
                    "              tenant: t-reg-a",
                    "              activity_tools: true",
                    "kanban:",
                    "  dispatch_in_gateway: false",
                    "  reconcile_orphans: false",
                ]
            )
            + "\n",
        )
        self._write_config(
            "syn-recip",
            "\n".join(
                [
                    "plugins:",
                    "  isolation: in_process",
                    "  entries:",
                    "    hermes-kanban-manual:",
                    "      settings:",
                    "        policy:",
                    "          version: 2",
                    "          boards:",
                    "            - board: board-reg-a",
                    "              tenant: t-reg-a",
                    "              activity_tools: true",
                    "kanban:",
                    "  dispatch_in_gateway: false",
                    "  reconcile_orphans: false",
                ]
            )
            + "\n",
        )
        self._write_config(
            "syn-absent",
            "plugins:\n  isolation: in_process\nkanban:\n  dispatch_in_gateway: false\n  reconcile_orphans: false\n",
        )
        self._write_config(
            "syn-invalid",
            "\n".join(
                [
                    "plugins:",
                    "  isolation: in_process",
                    "  entries:",
                    "    hermes-kanban-manual:",
                    "      settings:",
                    "        policy:",
                    "          version: 99",
                    "          boards: []",
                    "kanban:",
                    "  dispatch_in_gateway: false",
                    "  reconcile_orphans: false",
                ]
            )
            + "\n",
        )
        self._write_gateway_state(served)
        self._create_board("board-reg-a")
        self._insert_running_card(
            "board-reg-a",
            task_id="t_6b000001",
            assignee="syn-orch",
            tenant="t-reg-a",
            run_id=1,
            started_at=BASE_TS,
        )
        self._insert_running_card(
            "board-reg-a",
            task_id="t_6b000002",
            assignee="syn-worker",
            tenant="t-reg-a",
            run_id=2,
            started_at=BASE_TS,
        )

        marker = object()
        hplugins.publish_gateway_message_host(marker, lambda **kw: False)
        self.addCleanup(hplugins.clear_published_gateway_message_host, marker)

        manifest = PluginManifest(
            name="hermes-kanban-manual",
            version="0.1.0",
            source="user",
            path=str(REPO_ROOT),
        )
        expected_tools = {
            "kanban_start",
            "kanban_pause",
            "kanban_resume",
            "kanban_finish",
            "kanban_handoff",
            "kanban_ack",
            "kanban_progress",
            "kanban_manual_heartbeat",
        }

        def _register_real_profile(profile: str):
            reg_calls: list[str] = []
            tools: dict[str, object] = {}
            captured_regs: list[object] = []
            orig_wire = hd.wire_host_driver

            def _spy_wire(ctx_arg):
                reg_obj = orig_wire(ctx_arg)
                captured_regs.append(reg_obj)
                return reg_obj

            with self._enter_profile(profile):
                mgr = hplugins.get_plugin_manager()
                mgr._discovered = True
                mgr._sweep_finished = True
                ctx = hplugins.PluginContext(manifest, mgr)

                def _capture_tool(**kw):
                    reg_calls.append(str(kw["name"]))
                    tools[str(kw["name"])] = kw["handler"]

                with (
                    patch.object(ctx, "register_tool", side_effect=_capture_tool),
                    patch.object(hd, "wire_host_driver", side_effect=_spy_wire),
                ):
                    pkg.register(ctx)
            self.assertEqual(len(reg_calls), 8, f"{profile} registered tools: {reg_calls}")
            self.assertEqual(set(reg_calls), expected_tools)
            self.assertEqual(len(captured_regs), 1)
            reg_obj = captured_regs[0]
            if reg_obj.unload is not None:
                self.addCleanup(reg_obj.unload)
            return ctx, mgr, tools, reg_obj

        # (1) Driver instance (syn-orch): valid policy + self_delivery -> single HostDelivery,
        #     tool coordinator has scan_runtime=None & register_unload=False, handoff+progress work.
        delivery_inits: list[object] = []
        orig_deliv_init = hd_deliv.HostDelivery.__init__

        def _count_deliv_init(self_d, *a, **kw):
            delivery_inits.append(self_d)
            return orig_deliv_init(self_d, *a, **kw)

        with patch.object(hd_deliv.HostDelivery, "__init__", _count_deliv_init):
            _, mgr_o, tools_o, reg_o = _register_real_profile("syn-orch")
        self.assertEqual(len(delivery_inits), 1)
        self.assertIs(delivery_inits[0], reg_o.delivery)
        self.assertTrue(reg_o.registered)
        self.assertIsNotNone(reg_o.delivery)
        coord_o = tools_o["kanban_handoff"].__self__
        self.assertIsNone(coord_o._scan_runtime)
        # Only host_unload is registered (register_unload=False on register_h1_tools).
        unload_cbs = list(getattr(mgr_o, "_unload_callbacks", ()))
        if unload_cbs:
            self.assertEqual(len(unload_cbs), 1)

        with self._enter_profile("syn-orch"):
            prog_o = json.loads(
                tools_o["kanban_progress"](
                    {"board": "board-reg-a", "task_id": "t_6b000001", "run_id": 1, "evidence": "orch-step-1"}
                )
            )
            self.assertTrue(prog_o["ok"], prog_o)
            self.assertEqual(prog_o["progress"]["progress_seq"], 1)

            hoff_o = json.loads(
                tools_o["kanban_handoff"](
                    {
                        "board": "board-reg-a",
                        "task_id": "t_6b000001",
                        "run_id": 1,
                        "request_id": "req-reg-a1",
                        "recipient": "syn-recip",
                        "report": "intermediate",
                        "summary": "handoff via register",
                        "completed": "done part",
                        "remaining": "rest",
                        "next_action": "ack",
                    }
                )
            )
            self.assertTrue(hoff_o["ok"], hoff_o)
            hid = hoff_o["persistence"]["handoff_id"]

            # Tenant is never accepted from tool args.
            bad_tenant_arg = json.loads(
                tools_o["kanban_progress"](
                    {
                        "board": "board-reg-a",
                        "task_id": "t_6b000001",
                        "run_id": 1,
                        "tenant": "t-fake",
                        "evidence": "injected",
                    }
                )
            )
            self.assertFalse(bad_tenant_arg["ok"])
            self.assertIn(bad_tenant_arg["code"], ("identity_override", "validation_error"))

        # (2) Non-driver recipient instance (syn-recip, no self_delivery): kanban_ack succeeds,
        #     kanban_manual_heartbeat returns unqualified_binding, no hooks registered.
        _, _, tools_r, reg_r = _register_real_profile("syn-recip")
        self.assertFalse(reg_r.registered)
        self.assertIsNone(reg_r.delivery)
        self.assertIsNone(reg_r.unload)
        with self._enter_profile("syn-recip"):
            self.assertFalse(lifecycle.has_hook("pre_llm_call"))
            self.assertFalse(lifecycle.has_hook("post_llm_call"))
            ack_r = json.loads(
                tools_r["kanban_ack"](
                    {"board": "board-reg-a", "task_id": "t_6b000001", "run_id": 1, "handoff_id": hid}
                )
            )
            self.assertTrue(ack_r["ok"], ack_r)
            self.assertTrue(ack_r["ack"]["acked"])
            self.assertEqual(ack_r["ack"]["acked_by"], "syn-recip")

        # (3) Non-driver assignee instance (syn-worker, no self_delivery): handoff & progress work;
        #     heartbeat returns unqualified_binding.
        _, _, tools_w, reg_w = _register_real_profile("syn-worker")
        self.assertFalse(reg_w.registered)
        self.assertIsNone(reg_w.delivery)
        self.assertIsNone(reg_w.unload)
        with self._enter_profile("syn-worker"):
            prog_w = json.loads(
                tools_w["kanban_progress"](
                    {"board": "board-reg-a", "task_id": "t_6b000002", "run_id": 2, "evidence": "worker-step"}
                )
            )
            self.assertTrue(prog_w["ok"], prog_w)
            hoff_w = json.loads(
                tools_w["kanban_handoff"](
                    {
                        "board": "board-reg-a",
                        "task_id": "t_6b000002",
                        "run_id": 2,
                        "request_id": "req-reg-w1",
                        "recipient": "syn-recip",
                        "report": "intermediate",
                        "summary": "worker handoff",
                        "completed": "a",
                        "remaining": "b",
                        "next_action": "ack",
                    }
                )
            )
            self.assertTrue(hoff_w["ok"], hoff_w)
            hb_w = json.loads(
                tools_w["kanban_manual_heartbeat"](
                    {"board": "board-reg-a", "task_id": "t_6b000002", "run_id": 2, "note": "alive"}
                )
            )
            self.assertFalse(hb_w["ok"])
            self.assertEqual(hb_w["code"], "unqualified_binding")

        # Negative scope controls on bound handler: ambient mismatch, session profile mismatch, unserved.
        with self._enter_profile("syn-other"):
            amb_res = json.loads(
                tools_w["kanban_progress"](
                    {"board": "board-reg-a", "task_id": "t_6b000002", "run_id": 2, "evidence": "amb"}
                )
            )
            self.assertFalse(amb_res["ok"])
            self.assertEqual(amb_res["code"], "unqualified_binding")

        with self._enter_profile("syn-worker"):
            toks_bad = session_context.set_session_vars(session_id="sess-bad", profile="syn-other")
            try:
                sess_res = json.loads(
                    tools_w["kanban_progress"](
                        {"board": "board-reg-a", "task_id": "t_6b000002", "run_id": 2, "evidence": "sess"}
                    )
                )
            finally:
                session_context.clear_session_vars(toks_bad)
            self.assertFalse(sess_res["ok"])
            self.assertEqual(sess_res["code"], "unqualified_binding")

        self._write_gateway_state(["default", "syn-orch", "syn-recip", "syn-other"])
        with self._enter_profile("syn-worker"):
            unserv_res = json.loads(
                tools_w["kanban_progress"](
                    {"board": "board-reg-a", "task_id": "t_6b000002", "run_id": 2, "evidence": "unserv"}
                )
            )
            self.assertFalse(unserv_res["ok"])
            self.assertEqual(unserv_res["code"], "unqualified_binding")
        self._write_gateway_state(served)

        # (4) Absent policy and invalid policy keep unqualified_binding on all 4 H1 tools.
        for bad_prof in ("syn-absent", "syn-invalid"):
            _, _, bad_tools, bad_reg = _register_real_profile(bad_prof)
            self.assertFalse(bad_reg.registered)
            with self._enter_profile(bad_prof):
                for tname, targs in (
                    (
                        "kanban_handoff",
                        {
                            "board": "board-reg-a",
                            "task_id": "t_6b000001",
                            "run_id": 1,
                            "request_id": "req-bad",
                            "recipient": "syn-recip",
                            "report": "intermediate",
                            "summary": "s",
                            "completed": "c",
                            "remaining": "r",
                            "next_action": "n",
                        },
                    ),
                    (
                        "kanban_ack",
                        {"board": "board-reg-a", "task_id": "t_6b000001", "run_id": 1, "handoff_id": hid},
                    ),
                    (
                        "kanban_progress",
                        {"board": "board-reg-a", "task_id": "t_6b000001", "run_id": 1, "evidence": "e"},
                    ),
                    (
                        "kanban_manual_heartbeat",
                        {"board": "board-reg-a", "task_id": "t_6b000001", "run_id": 1, "note": "n"},
                    ),
                ):
                    resp = json.loads(bad_tools[tname](targs))
                    self.assertFalse(resp["ok"], (bad_prof, tname, resp))
                    self.assertEqual(resp["code"], "unqualified_binding", (bad_prof, tname, resp))

        # (5) Host wiring raises -> all 8 tools registered exactly once, unbound tools fail closed.
        fail_calls: list[str] = []

        class _CountingFailingCtx(_FakeHostRegisterContext):
            def register_tool(self, **kwargs) -> None:
                fail_calls.append(str(kwargs["name"]))
                super().register_tool(**kwargs)

            def register_platform_handler(self, platform: str, factory) -> None:
                raise RuntimeError("simulated wiring exception")

        ctx_fail = _CountingFailingCtx(
            owner_profile="syn-orch",
            served_profiles=served,
            policy_data={
                "version": 2,
                "boards": [
                    {
                        "board": "board-reg-a",
                        "tenant": "t-reg-a",
                        "activity_tools": True,
                    }
                ],
                "self_delivery": {"origin": {"platform": "syn", "chat_id": "chat-syn-orch"}},
            },
        )
        with self._enter_profile("syn-orch"):
            with self.assertLogs(pkg.__name__, level="ERROR") as cm_fail:
                pkg.register(ctx_fail)
        self.assertEqual(len(fail_calls), 8, fail_calls)
        self.assertEqual(set(fail_calls), expected_tools)
        self.assertEqual(ctx_fail.unload_callbacks, [])
        self.assertTrue(any(rec.exc_info is not None for rec in cm_fail.records))
        with self._enter_profile("syn-orch"):
            unb_fail = json.loads(
                ctx_fail.tools["kanban_progress"]["handler"](
                    {"board": "board-reg-a", "task_id": "t_6b000001", "run_id": 1, "evidence": "fail"}
                )
            )
            self.assertFalse(unb_fail["ok"])
            self.assertEqual(unb_fail["code"], "unqualified_binding")

        # Verify persisted activity in board-reg-a's own activity.db.
        with hs.open_board_store("board-reg-a", open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            snap1 = bs.activity_store.get_task_snapshot(
                board_id="board-reg-a", tenant_id="t-reg-a", task_id="t_6b000001"
            )
            self.assertEqual(snap1.progress_seq, 1)

    # ── Cross-Board Isolation Detector: service isolation via pkg.register ─

    def test_s6b_c_cross_board_isolation_via_register(self) -> None:
        """Two policy boards registered via pkg.register isolate writes to each board's own service."""
        from hermes_cli import plugins as hplugins
        from hermes_cli.plugins_manifest import PluginManifest

        pkg = _load_package()
        hs = _import_mod("host_store")

        served = ["default", "syn-worker", "syn-recip"]
        self._create_profile("default", orchestrator_profile="default")
        self._create_profile("syn-recip")
        self._write_config(
            "syn-worker",
            "\n".join(
                [
                    "plugins:",
                    "  isolation: in_process",
                    "  entries:",
                    "    hermes-kanban-manual:",
                    "      settings:",
                    "        policy:",
                    "          version: 2",
                    "          boards:",
                    "            - board: board-iso-xa",
                    "              tenant: t-xa",
                    "              activity_tools: true",
                    "            - board: board-iso-xb",
                    "              tenant: t-xb",
                    "              activity_tools: true",
                    "kanban:",
                    "  dispatch_in_gateway: false",
                    "  reconcile_orphans: false",
                ]
            )
            + "\n",
        )
        self._write_gateway_state(served)
        bdir_a = self._create_board("board-iso-xa")
        bdir_b = self._create_board("board-iso-xb")
        self._insert_running_card(
            "board-iso-xa", task_id="t_6b000010", assignee="syn-worker", tenant="t-xa", run_id=1, started_at=BASE_TS
        )
        self._insert_running_card(
            "board-iso-xb", task_id="t_6b000020", assignee="syn-worker", tenant="t-xb", run_id=1, started_at=BASE_TS
        )

        marker = object()
        hplugins.publish_gateway_message_host(marker, lambda **kw: False)
        self.addCleanup(hplugins.clear_published_gateway_message_host, marker)

        manifest = PluginManifest(
            name="hermes-kanban-manual",
            version="0.1.0",
            source="user",
            path=str(REPO_ROOT),
        )
        tools: dict[str, object] = {}
        with self._enter_profile("syn-worker"):
            mgr = hplugins.get_plugin_manager()
            mgr._discovered = True
            mgr._sweep_finished = True
            ctx = hplugins.PluginContext(manifest, mgr)
            with patch.object(ctx, "register_tool", side_effect=lambda **kw: tools.__setitem__(str(kw["name"]), kw["handler"])):
                pkg.register(ctx)

        # Call naming board B writes to board B's activity.db only; board A leaf does not even exist yet.
        with self._enter_profile("syn-worker"):
            prog_b = json.loads(
                tools["kanban_progress"](
                    {"board": "board-iso-xb", "task_id": "t_6b000020", "run_id": 1, "evidence": "xb-only"}
                )
            )
            self.assertTrue(prog_b["ok"], prog_b)
            self.assertEqual(prog_b["board"], "board-iso-xb")
            self.assertFalse((bdir_a / "hermes-kanban-manual" / "activity.db").exists())
            self.assertTrue((bdir_b / "hermes-kanban-manual" / "activity.db").is_file())

            # Cross-board task mismatch fails closed.
            cross_bad = json.loads(
                tools["kanban_progress"](
                    {"board": "board-iso-xb", "task_id": "t_6b000010", "run_id": 1, "evidence": "cross"}
                )
            )
            self.assertFalse(cross_bad["ok"])
            self.assertEqual(cross_bad["code"], "unqualified_binding")

            # Call naming board A writes to board A's activity.db only.
            hoff_a = json.loads(
                tools["kanban_handoff"](
                    {
                        "board": "board-iso-xa",
                        "task_id": "t_6b000010",
                        "run_id": 1,
                        "request_id": "req-xa-1",
                        "recipient": "syn-recip",
                        "report": "intermediate",
                        "summary": "xa handoff",
                        "completed": "x",
                        "remaining": "y",
                        "next_action": "ack",
                    }
                )
            )
            self.assertTrue(hoff_a["ok"], hoff_a)

        with hs.open_board_store("board-iso-xa", open_ledger=False, open_activity=True, open_receiver=False) as bs_a:
            assert bs_a.activity_store is not None
            states_a = bs_a.activity_store.list_task_states(board_id="board-iso-xa")
            self.assertEqual([s.task_id for s in states_a], ["t_6b000010"])
            self.assertEqual(states_a[0].progress_seq, 0)
        with hs.open_board_store("board-iso-xb", open_ledger=False, open_activity=True, open_receiver=False) as bs_b:
            assert bs_b.activity_store is not None
            states_b = bs_b.activity_store.list_task_states(board_id="board-iso-xb")
            self.assertEqual([s.task_id for s in states_b], ["t_6b000020"])
            self.assertEqual(states_b[0].progress_seq, 1)

    # ── Unheld Board Sync Detector: tool-handler sync on unheld board ─────

    def test_s6b_d_tool_handler_syncs_task_state_on_unheld_board(self) -> None:
        """Tool call on an unheld board syncs task_state and observes owner/run changes between calls."""
        from hermes_cli import kanban_db, plugins as hplugins
        from hermes_cli.plugins_manifest import PluginManifest

        pkg = _load_package()
        hs = _import_mod("host_store")

        served = ["default", "syn-owner-a", "syn-owner-b", "syn-recip"]
        self._create_profile("default", orchestrator_profile="default")
        self._create_profile("syn-recip")
        for owner_name in ("syn-owner-a", "syn-owner-b"):
            self._write_config(
                owner_name,
                "\n".join(
                    [
                        "plugins:",
                        "  isolation: in_process",
                        "  entries:",
                        "    hermes-kanban-manual:",
                        "      settings:",
                        "        policy:",
                        "          version: 2",
                        "          boards:",
                        "            - board: board-uhb-sync",
                        "              tenant: t-sync",
                        "              activity_tools: true",
                        "kanban:",
                        "  dispatch_in_gateway: false",
                        "  reconcile_orphans: false",
                    ]
                )
                + "\n",
            )
        self._write_gateway_state(served)
        bdir = self._create_board("board-uhb-sync")
        self._insert_running_card(
            "board-uhb-sync",
            task_id="t_6b000030",
            assignee="syn-owner-a",
            tenant="t-sync",
            run_id=1,
            started_at=BASE_TS,
        )

        marker = object()
        hplugins.publish_gateway_message_host(marker, lambda **kw: False)
        self.addCleanup(hplugins.clear_published_gateway_message_host, marker)

        manifest = PluginManifest(
            name="hermes-kanban-manual",
            version="0.1.0",
            source="user",
            path=str(REPO_ROOT),
        )

        def _reg(profile: str) -> dict[str, object]:
            out: dict[str, object] = {}
            with self._enter_profile(profile):
                mgr = hplugins.get_plugin_manager()
                mgr._discovered = True
                mgr._sweep_finished = True
                ctx = hplugins.PluginContext(manifest, mgr)
                with patch.object(ctx, "register_tool", side_effect=lambda **kw: out.__setitem__(str(kw["name"]), kw["handler"])):
                    pkg.register(ctx)
            return out

        tools_a = _reg("syn-owner-a")
        tools_b = _reg("syn-owner-b")

        # Call 1: board is completely unheld (no runner.lock, no ledger.db, zero ticks); syn-owner-a syncs & records progress.
        with self._enter_profile("syn-owner-a"):
            r1 = json.loads(
                tools_a["kanban_progress"](
                    {"board": "board-uhb-sync", "task_id": "t_6b000030", "run_id": 1, "evidence": "step-1"}
                )
            )
            self.assertTrue(r1["ok"], r1)
            self.assertEqual(r1["progress"]["progress_seq"], 1)
        self.assertFalse((bdir / "hermes-kanban-manual" / "runner.lock").exists())
        self.assertFalse((bdir / "hermes-kanban-manual" / "ledger.db").exists())

        with hs.open_board_store("board-uhb-sync", open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            snap = bs.activity_store.get_task_snapshot(
                board_id="board-uhb-sync", tenant_id="t-sync", task_id="t_6b000030"
            )
            self.assertEqual(snap.owner_id, "syn-owner-a")
            self.assertEqual(snap.current_manual_run_id, 1)

        # Owner change in kanban.db between calls: syn-owner-a -> syn-owner-b.
        conn = sqlite3.connect(str(kanban_db.kanban_db_path("board-uhb-sync")))
        try:
            conn.execute(
                "UPDATE tasks SET assignee = 'syn-owner-b', claim_lock = 'manual:syn-owner-b' WHERE id = 't_6b000030'"
            )
            conn.execute(
                "UPDATE task_runs SET profile = 'syn-owner-b', claim_lock = 'manual:syn-owner-b' WHERE id = 1"
            )
            conn.commit()
        finally:
            conn.close()

        with self._enter_profile("syn-owner-a"):
            r2_old = json.loads(
                tools_a["kanban_progress"](
                    {"board": "board-uhb-sync", "task_id": "t_6b000030", "run_id": 1, "evidence": "old-owner"}
                )
            )
            self.assertFalse(r2_old["ok"])
            self.assertEqual(r2_old["code"], "unauthorized")

        with self._enter_profile("syn-owner-b"):
            r2_new = json.loads(
                tools_b["kanban_progress"](
                    {"board": "board-uhb-sync", "task_id": "t_6b000030", "run_id": 1, "evidence": "owner-b-step"}
                )
            )
            self.assertTrue(r2_new["ok"], r2_new)
            self.assertEqual(r2_new["progress"]["progress_seq"], 2)

        with hs.open_board_store("board-uhb-sync", open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            snap2 = bs.activity_store.get_task_snapshot(
                board_id="board-uhb-sync", tenant_id="t-sync", task_id="t_6b000030"
            )
            self.assertEqual(snap2.owner_id, "syn-owner-b")
            self.assertEqual(snap2.current_manual_run_id, 1)

        # Run change in kanban.db between calls: run 1 -> run 2.
        conn = sqlite3.connect(str(kanban_db.kanban_db_path("board-uhb-sync")))
        try:
            conn.execute(
                "UPDATE task_runs SET status = 'done', ended_at = ? WHERE id = 1",
                (BASE_TS + 200,),
            )
            conn.execute(
                """
                INSERT INTO task_runs (
                    id, task_id, status, profile, claim_lock,
                    started_at, ended_at, outcome, worker_pid
                ) VALUES (2, 't_6b000030', 'running', 'syn-owner-b', 'manual:syn-owner-b', ?, NULL, NULL, NULL)
                """,
                (BASE_TS + 210,),
            )
            conn.execute("UPDATE tasks SET current_run_id = 2 WHERE id = 't_6b000030'")
            conn.commit()
        finally:
            conn.close()

        with self._enter_profile("syn-owner-b"):
            r3_stale = json.loads(
                tools_b["kanban_progress"](
                    {"board": "board-uhb-sync", "task_id": "t_6b000030", "run_id": 1, "evidence": "stale-run"}
                )
            )
            self.assertFalse(r3_stale["ok"])
            self.assertEqual(r3_stale["code"], "unqualified_binding")

            r3_new = json.loads(
                tools_b["kanban_progress"](
                    {"board": "board-uhb-sync", "task_id": "t_6b000030", "run_id": 2, "evidence": "owner-b-step"}
                )
            )
            self.assertTrue(r3_new["ok"], r3_new)
            self.assertTrue(r3_new["progress"]["advanced"])
            self.assertFalse(r3_new["progress"]["duplicate"])
            self.assertEqual(r3_new["progress"]["progress_seq"], 3)

        with hs.open_board_store("board-uhb-sync", open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            snap3 = bs.activity_store.get_task_snapshot(
                board_id="board-uhb-sync", tenant_id="t-sync", task_id="t_6b000030"
            )
            self.assertEqual(snap3.owner_id, "syn-owner-b")
            self.assertEqual(snap3.current_manual_run_id, 2)
            self.assertEqual(snap3.progress_seq, 3)


if __name__ == "__main__":
    unittest.main()
