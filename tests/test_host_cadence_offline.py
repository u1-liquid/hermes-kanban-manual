"""Offline cadence and async driver detectors for host_driver.HostAsyncDriver.

Covers immediate first tick, 600s alignment without catch-up, no-overlap gating,
scope/pause/connection skip logging, asyncio.to_thread contextvar propagation,
and idempotent cancellation drain using synthetic profiles without per-profile env pins.

Pure offline detectors with fake engine, fake adapter, injected monotonic clock
and sleep, plus isolated TMPDIR root for real contextvar propagation tests.
"""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
import importlib
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch


REPO_ROOT = Path(__file__).resolve().parents[1]
PKG_NAME = "hermes_kanban_manual_cadence_offline"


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


class _FakeMonotonic:
    def __init__(self, start: float = 1000.0) -> None:
        self._now = float(start)
        self._lock = threading.Lock()

    def now(self) -> float:
        with self._lock:
            return self._now

    def advance(self, delta: float) -> float:
        with self._lock:
            self._now += float(delta)
            return self._now


class _FakeAdapter:
    def __init__(self, *, connected: bool = True) -> None:
        self.is_connected = connected


class _FakeContext:
    def __init__(
        self,
        *,
        owner_profile: str,
        served_profiles: list[str],
        role: str = "gateway",
    ) -> None:
        self._owner_profile = owner_profile
        self._served_profiles = list(served_profiles)
        self._role = role

    @property
    def profile_name(self) -> str:
        from hermes_cli.profiles import get_active_profile_name

        return get_active_profile_name()

    def sdk_profiles(self) -> tuple[list[str], str]:
        return (list(self._served_profiles), self._owner_profile)

    def process_role(self) -> str:
        return self._role


class _FakeEngine:
    def __init__(self, on_run=None) -> None:
        self._on_run = on_run
        self.run_calls: int = 0
        self.shutdown_calls: list[dict] = []
        self._lock = threading.Lock()

    def run_boards(self) -> dict:
        with self._lock:
            self.run_calls += 1
            call_num = self.run_calls
        if self._on_run is not None:
            return self._on_run(call_num)
        return {"ok": True, "reason": "ok", "boards": {}}

    def shutdown(self, *, now_ts=None, blocking: bool = False) -> dict:
        with self._lock:
            self.shutdown_calls.append({"now_ts": now_ts, "blocking": blocking})
        return {"ok": True, "deferred": False, "boards": {}}


class HostCadenceOfflineTests(unittest.TestCase):
    """Pure offline cadence, gating, overlap, context propagation, and cancellation tests."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(dir=_temp_base_dir(), prefix="hostcad_")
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

    def _profile_dir(self, name: str) -> Path:
        if name == "default":
            return self._hermes_home
        return self._hermes_home / "profiles" / name

    def _create_profile(self, name: str) -> Path:
        pdir = self._profile_dir(name)
        pdir.mkdir(parents=True, exist_ok=True, mode=0o700)
        cfg = pdir / "config.yaml"
        cfg.write_text("plugins:\n  isolation: in_process\n", encoding="utf-8")
        return pdir

    def _write_gateway_state(self, served: list[str]) -> None:
        (self._hermes_home / "gateway_state.json").write_text(
            json.dumps({"gateway_state": "running", "served_profiles": list(served)}),
            encoding="utf-8",
        )

    @contextmanager
    def _enter_profile(self, name: str):
        from hermes_constants import reset_hermes_home_override, set_hermes_home_override

        token = set_hermes_home_override(self._profile_dir(name))
        try:
            yield
        finally:
            reset_hermes_home_override(token)

    def _make_scope(self, owner: str = "syn-orch"):
        hp = _import_mod("host_policy")
        served = ["default", owner]
        self._create_profile("default")
        self._create_profile(owner)
        self._write_gateway_state(served)
        ctx = _FakeContext(owner_profile=owner, served_profiles=served)
        with self._enter_profile(owner):
            scope = hp.PluginScope.capture_at_register(ctx)
        self.assertEqual(scope.owner, owner)
        return ctx, scope

    # ── 1 & 2: Immediate first tick + 600s alignment without catch-up ───────

    def test_immediate_first_tick_and_600s_alignment_without_catchup(self) -> None:
        """Immediate tick at t0, then smallest t0 + 600*k > now; long tick skips missed slot without catch-up."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")

        _, scope = self._make_scope("syn-orch")
        mono = _FakeMonotonic(1000.0)
        tick_starts: list[float] = []
        sleep_durations: list[float] = []

        # Tick 1 (at 1000): takes 10s -> 1010 -> sleep 590 to 1600.
        # Tick 2 (at 1600): long tick takes 750s -> 2350 (misses 2200) -> sleep 450 to 2800 (no catch-up).
        # Tick 3 (at 2800): exact boundary 600s -> 3400 -> sleep 600 to 4000 (strictly > now).
        durations = {1: 10.0, 2: 750.0, 3: 600.0}

        def _on_run(call_num: int) -> dict:
            tick_starts.append(mono.now())
            mono.advance(durations[call_num])
            return {"ok": True, "reason": "ok", "boards": {}}

        engine = _FakeEngine(on_run=_on_run)
        adapter = _FakeAdapter(connected=True)

        async def _fake_sleep(delay: float) -> None:
            sleep_durations.append(delay)
            mono.advance(delay)
            if len(sleep_durations) >= 3:
                raise asyncio.CancelledError

        driver = hd.HostAsyncDriver(
            engine=engine,
            scope=scope,
            scope_checker=lambda _s: hp.ScopeCheckResult(ok=True, reason="ok", owner="syn-orch"),
            check_paused=lambda: False,
            monotonic=mono.now,
            sleep=_fake_sleep,
        )

        async def _run():
            with self.assertRaises(asyncio.CancelledError):
                await driver.run(adapter)

        asyncio.run(_run())

        self.assertEqual(tick_starts, [1000.0, 1600.0, 2800.0])
        self.assertEqual(sleep_durations, [590.0, 450.0, 600.0])
        self.assertEqual(engine.run_calls, 3)

    # ── 3: No overlap (slow tick causes next due tick to skip and log) ──────

    def test_no_overlap_slow_tick_skips_and_logs(self) -> None:
        """A slow in-flight tick causes a concurrent due tick to be skipped and logged; never overlaps."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")

        _, scope = self._make_scope("syn-orch")
        entered = threading.Event()
        release = threading.Event()
        active_now = 0
        max_concurrent = 0
        count_lock = threading.Lock()

        def _slow_run(call_num: int) -> dict:
            nonlocal active_now, max_concurrent
            with count_lock:
                active_now += 1
                if active_now > max_concurrent:
                    max_concurrent = active_now
            try:
                if call_num == 1:
                    entered.set()
                    release.wait(timeout=30.0)
                return {"ok": True, "reason": "ok", "boards": {}}
            finally:
                with count_lock:
                    active_now -= 1

        engine = _FakeEngine(on_run=_slow_run)
        adapter = _FakeAdapter(connected=True)

        driver = hd.HostAsyncDriver(
            engine=engine,
            scope=scope,
            scope_checker=lambda _s: hp.ScopeCheckResult(ok=True, reason="ok", owner="syn-orch"),
            check_paused=lambda: False,
        )

        async def _scenario():
            t1 = asyncio.create_task(driver.tick_once(adapter))
            self.assertTrue(await asyncio.to_thread(entered.wait, 30.0))

            with self.assertLogs(hd.__name__, level="INFO") as cm:
                res_overlap = await driver.tick_once(adapter)

            self.assertTrue(res_overlap.get("skipped"))
            self.assertEqual(res_overlap.get("reason"), "previous_tick_running")
            self.assertTrue(
                any("previous_tick_running" in msg for msg in cm.output),
                cm.output,
            )
            self.assertEqual(engine.run_calls, 1)

            release.set()
            await t1

            res_after = await driver.tick_once(adapter)
            self.assertTrue(res_after.get("ok"))

        asyncio.run(_scenario())

        self.assertEqual(max_concurrent, 1)
        self.assertEqual(engine.run_calls, 2)

    # ── 4: Skip on scope false, paused, disconnected (with logged reasons) ──

    def test_skip_on_scope_false_paused_and_disconnected_with_logged_reasons(self) -> None:
        """Each skip condition skips engine.run_boards and logs its reason; healthy tick proceeds."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")

        _, scope = self._make_scope("syn-orch")
        engine = _FakeEngine()
        adapter = _FakeAdapter(connected=True)
        state = {
            "scope_res": hp.ScopeCheckResult(ok=False, reason="scope_ambient_mismatch", owner="syn-orch"),
            "paused": False,
        }

        driver = hd.HostAsyncDriver(
            engine=engine,
            scope=scope,
            scope_checker=lambda _s: state["scope_res"],
            check_paused=lambda: state["paused"],
        )

        async def _scenario():
            # (a) scope_ok() false
            with self.assertLogs(hd.__name__, level="INFO") as cm_scope:
                r_scope = await driver.tick_once(adapter)
            self.assertTrue(r_scope.get("skipped"))
            self.assertEqual(r_scope.get("reason"), "scope_ambient_mismatch")
            self.assertTrue(any("scope_ambient_mismatch" in m for m in cm_scope.output), cm_scope.output)
            self.assertEqual(engine.run_calls, 0)

            # (b) check_paused engaged
            state["scope_res"] = hp.ScopeCheckResult(ok=True, reason="ok", owner="syn-orch")
            state["paused"] = True
            with self.assertLogs(hd.__name__, level="INFO") as cm_pause:
                r_pause = await driver.tick_once(adapter)
            self.assertTrue(r_pause.get("skipped"))
            self.assertEqual(r_pause.get("reason"), "estop_engaged")
            self.assertTrue(any("estop_engaged" in m for m in cm_pause.output), cm_pause.output)
            self.assertEqual(engine.run_calls, 0)

            # (c) adapter.is_connected is False
            state["paused"] = False
            adapter.is_connected = False
            with self.assertLogs(hd.__name__, level="INFO") as cm_disc:
                r_disc = await driver.tick_once(adapter)
            self.assertTrue(r_disc.get("skipped"))
            self.assertEqual(r_disc.get("reason"), "adapter_disconnected")
            self.assertTrue(any("adapter_disconnected" in m for m in cm_disc.output), cm_disc.output)
            self.assertEqual(engine.run_calls, 0)

            # (d) healthy control -> executes run_boards
            adapter.is_connected = True
            r_ok = await driver.tick_once(adapter)
            self.assertTrue(r_ok.get("ok"))
            self.assertEqual(engine.run_calls, 1)

        asyncio.run(_scenario())

    # ── 5: Context propagation into asyncio.to_thread ───────────────────────

    def test_context_propagation_into_to_thread_sees_owner_scope(self) -> None:
        """scope_ok() (2) evaluated inside asyncio.to_thread sees the owner scope via contextvars."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")

        served = ["default", "syn-orch", "syn-other"]
        self._create_profile("default")
        self._create_profile("syn-orch")
        self._create_profile("syn-other")
        self._write_gateway_state(served)

        ctx = _FakeContext(owner_profile="syn-orch", served_profiles=served)
        with self._enter_profile("syn-orch"):
            scope = hp.PluginScope.capture_at_register(ctx)
        self.assertEqual(scope.owner, "syn-orch")

        main_tid = threading.get_ident()
        observed: list[dict] = []

        def _inspect_in_thread(_call_num: int) -> dict:
            sres = hp.scope_ok(scope)
            observed.append(
                {
                    "tid": threading.get_ident(),
                    "profile_name": ctx.profile_name,
                    "scope_ok": sres.ok,
                    "scope_reason": sres.reason,
                    "scope_owner": sres.owner,
                }
            )
            return {"ok": True, "reason": "ok", "boards": {}}

        engine = _FakeEngine(on_run=_inspect_in_thread)
        adapter = _FakeAdapter(connected=True)
        mono = _FakeMonotonic(1000.0)

        async def _stop_after_first(_delay: float) -> None:
            raise asyncio.CancelledError

        driver = hd.HostAsyncDriver(
            engine=engine,
            scope=scope,
            check_paused=lambda: False,
            monotonic=mono.now,
            sleep=_stop_after_first,
        )

        async def _scenario():
            # Spawn under syn-orch's contextvar override (mirroring ctx.spawn_task in connect()).
            with self._enter_profile("syn-orch"):
                task = asyncio.create_task(driver.run(adapter), name="kmw-runner")
            # Outside the with-block, event loop ambient profile is back to default (not syn-orch).
            self.assertEqual(ctx.profile_name, "default")
            with self.assertRaises(asyncio.CancelledError):
                await task

        asyncio.run(_scenario())

        self.assertEqual(len(observed), 1)
        rec = observed[0]
        self.assertNotEqual(rec["tid"], main_tid)
        self.assertEqual(rec["profile_name"], "syn-orch")
        self.assertTrue(rec["scope_ok"], rec)
        self.assertEqual(rec["scope_reason"], "ok")
        self.assertEqual(rec["scope_owner"], "syn-orch")

        # Negative control: spawning under a different profile's scope fails scope_ok (2) and skips run_boards.
        engine_neg = _FakeEngine()
        driver_neg = hd.HostAsyncDriver(
            engine=engine_neg,
            scope=scope,
            check_paused=lambda: False,
            monotonic=mono.now,
            sleep=_stop_after_first,
        )

        async def _neg_scenario():
            with self._enter_profile("syn-other"):
                task_neg = asyncio.create_task(driver_neg.run(adapter), name="kmw-runner")
            with self.assertLogs(hd.__name__, level="WARNING") as cm_neg:
                with self.assertRaises(asyncio.CancelledError):
                    await task_neg
            self.assertTrue(
                any("scope_ambient_mismatch" in m for m in cm_neg.output),
                cm_neg.output,
            )

        asyncio.run(_neg_scenario())
        self.assertEqual(engine_neg.run_calls, 0)

    # ── 6: Cancellation sets fence and drains once (idempotent) ─────────────

    def test_cancellation_sets_fence_and_drains_once_idempotent(self) -> None:
        """Cancelling the driver task sets the fence, calls engine.shutdown(blocking=False) once, and unload is idempotent."""
        hd = _import_mod("host_driver")
        hp = _import_mod("host_policy")

        _, scope = self._make_scope("syn-orch")
        engine = _FakeEngine()
        adapter = _FakeAdapter(connected=True)
        mono = _FakeMonotonic(1000.0)
        sleeping = asyncio.Event()
        sleep_blocker = asyncio.Event()

        async def _wait_sleep(_delay: float) -> None:
            sleeping.set()
            await sleep_blocker.wait()

        driver = hd.HostAsyncDriver(
            engine=engine,
            scope=scope,
            scope_checker=lambda _s: hp.ScopeCheckResult(ok=True, reason="ok", owner="syn-orch"),
            check_paused=lambda: False,
            monotonic=mono.now,
            sleep=_wait_sleep,
        )

        async def _scenario():
            task = asyncio.create_task(driver.run(adapter), name="kmw-runner")
            driver.attach_task(task)
            await asyncio.wait_for(sleeping.wait(), timeout=10.0)
            self.assertEqual(engine.run_calls, 1)
            self.assertFalse(driver.stopped)

            # Cancel via unload -> sets fence, cancels task, drains once without pinned now_ts.
            driver.unload()
            with self.assertRaises(asyncio.CancelledError):
                await task

            self.assertTrue(driver.stopped)
            self.assertTrue(driver.drained)
            self.assertEqual(len(engine.shutdown_calls), 1)
            self.assertEqual(engine.shutdown_calls[0], {"now_ts": None, "blocking": False})

            # Repeated unload calls are idempotent (no additional drain).
            driver.unload()
            driver.unload()
            self.assertEqual(len(engine.shutdown_calls), 1)

            # Fenced driver refuses any subsequent tick.
            r_after = await driver.tick_once(adapter)
            self.assertTrue(r_after.get("skipped"))
            self.assertEqual(r_after.get("reason"), "driver_stopped")
            self.assertEqual(engine.run_calls, 1)

        asyncio.run(_scenario())


if __name__ == "__main__":
    unittest.main()
