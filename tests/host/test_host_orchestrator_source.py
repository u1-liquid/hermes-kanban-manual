"""Host-adapter tests for the real root-config orchestrator source adapter in host_policy.py.

Detectors:
- (a) test_root_config_source_per_tick_without_reload:
  * Four precedence cases against real default config.yaml: base only, override wins,
    invalid override (both HYBRID classes: per-board refusal leaves other boards unaffected;
    whole-section void includes hard-deleted board leftover), and base unset (no "" -> default fallback).
  * Archived board tombstone counts as existing (inert override does not void section).
  * Per-tick edits to root config.yaml between resolves (base changed, override added, override removed)
    take effect on the next resolve without plugin reload or manual cache clearing.
- (b) test_root_config_read_failure_fails_closed:
  * Good read populates LKG, then root config.yaml is broken (syntax error and non-mapping root).
  * Covers BOTH the fresh read path and the cached read path (via copy_config -> copy.deepcopy):
    both must return orchestrator_source_unreadable and NEVER route on the LKG value.
  * Fixing root config.yaml recovers on the next resolve without reload.
- (c) test_root_source_ignores_ambient_and_nonroot_entries:
  * Instance owned by synthetic profile `orch` reads default's values only.
  * `settings.boards` and `kanban.orchestrator_profile` in `orch`'s own config.yaml are ignored.
  * `ctx.get_config` is never called; `HERMES_PROFILE` / `HERMES_PROFILE_NAME` pins change nothing.
  * Owner ambient scope (`scope_ok()` (2)) is preserved after `load_root_config()` returns.
- (d) test_orchestrator_source_compat_detectors_and_ast_hygiene:
  * Compat detectors for `load_root_config` / `RootConfigUnavailable` (including real and injected
    `RootConfigUnavailable` raised -> `orchestrator_source_unreadable`), `read_error` attribute on
    a real native failed read (fresh & cached), native `board_exists`, and root-anchored `profile_exists`.
  * AST assertion over `host_policy.py`: every reference to `load_root_config` /
    `RootConfigUnavailable` is imported from `hermes_cli.config_effective` and from no other source;
    pure resolver functions stay free of file reads.
"""

from __future__ import annotations

import ast
from contextlib import contextmanager
import importlib
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest.mock import patch


REPO_ROOT = Path(__file__).resolve().parents[2]
PKG_NAME = "hermes_kanban_manual_orch_src"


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


def _clear_host_caches() -> None:
    from gateway import session_context
    from hermes_cli import config as hconfig
    from hermes_cli import config_effective
    from hermes_cli import config_read_errors
    from hermes_cli import kanban_db
    from hermes_cli import plugins as hplugins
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
    kanban_db._INITIALIZED_PATHS.clear()
    session_context.reset_session_vars()
    reset_hermes_home_key_cache()


class HostOrchestratorSourceTests(unittest.TestCase):
    """Real root-config orchestrator source tests in isolated TMPDIR fixture homes."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(dir=_temp_base_dir(), prefix="orchsrc_")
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

    def _write_yaml_live(self, home: Path, text: str) -> Path:
        """Write config.yaml directly without clearing host caches (mirrors real per-tick edits)."""
        home.mkdir(parents=True, exist_ok=True, mode=0o700)
        cfg = home / "config.yaml"
        cfg.write_text(text, encoding="utf-8")
        return cfg

    def _create_profile(self, name: str, config_yaml: str = "model: {}\n") -> Path:
        if name == "default":
            pdir = self._hermes_home
        else:
            pdir = self._hermes_home / "profiles" / name
            pdir.mkdir(parents=True, exist_ok=True, mode=0o700)
        self._write_yaml_live(pdir, config_yaml)
        return pdir

    def _create_board(self, slug: str) -> Path:
        from hermes_cli import kanban_db
        from hermes_cli import kanban_db_boards

        kanban_db_boards.create_board(slug)
        bdir = kanban_db.board_dir(slug)
        self.assertTrue(bdir.is_relative_to(self._hermes_home))
        return bdir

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

    def test_root_config_source_per_tick_without_reload(self) -> None:
        """Detector (a): real default config.yaml precedence (base only, override wins, HYBRID invalid override, base unset) + live edits between resolves without reload."""
        from hermes_cli import kanban_db_boards

        hp = _import_host_policy()
        resolver = hp.build_root_orchestrator_resolver()

        self._create_profile("default", "kanban:\n  orchestrator_profile: orch_a\n")
        self._create_profile("orch_a")
        self._create_profile("orch_b")
        self._create_profile("unserved_o")
        self._write_gateway_state(["default", "orch_a", "orch_b"])

        self._create_board("alpha")
        self._create_board("beta")
        self._create_board("gamma")
        self._create_board("archived_b")
        self._create_board("doomed")
        kanban_db_boards.remove_board("archived_b", archive=True)

        # 1. Base only (no override section) -> every board resolves to base with source='base'.
        for slug in ("alpha", "beta", "gamma"):
            res = resolver.resolve(slug)
            self.assertEqual(res.status, "mapped", f"base-only {slug}: {res}")
            self.assertEqual(res.profile, "orch_a", slug)
            self.assertEqual(res.source, "base", slug)
            self.assertEqual(res.reason, "ok", slug)

        # 'default' is accepted as a valid profile value; unserved profile -> orchestrator_not_served.
        self._write_yaml_live(self._hermes_home, "kanban:\n  orchestrator_profile: default\n")
        res_def = resolver.resolve("alpha")
        self.assertEqual((res_def.status, res_def.profile, res_def.source), ("mapped", "default", "base"))

        self._write_yaml_live(self._hermes_home, "kanban:\n  orchestrator_profile: unserved_o\n")
        res_unserved = resolver.resolve("alpha")
        self.assertEqual(res_unserved.status, "refused")
        self.assertEqual(res_unserved.reason, "orchestrator_not_served")

        # 2. Override wins (alpha -> override orch_b; beta, gamma -> base orch_a; archived tombstone inert).
        self._write_yaml_live(
            self._hermes_home,
            "kanban:\n"
            "  orchestrator_profile: orch_a\n"
            "plugins:\n"
            "  entries:\n"
            "    hermes-kanban-manual:\n"
            "      settings:\n"
            "        boards:\n"
            "          alpha:\n"
            "            orchestrator_profile: orch_b\n"
            "          archived_b:\n"
            "            orchestrator_profile: orch_b\n",
        )
        res_a = resolver.resolve("alpha")
        self.assertEqual((res_a.status, res_a.profile, res_a.source), ("mapped", "orch_b", "override"))
        res_b = resolver.resolve("beta")
        self.assertEqual((res_b.status, res_b.profile, res_b.source), ("mapped", "orch_a", "base"))
        res_g = resolver.resolve("gamma")
        self.assertEqual((res_g.status, res_g.profile, res_g.source), ("mapped", "orch_a", "base"))

        # 3a. Invalid override — HYBRID per-board class (existing slug with bad profile or malformed entry):
        #     only affected board is refused (never falls back to base); other boards are unaffected!
        per_board_cases: list[tuple[str, str]] = [
            (
                "unknown_profile",
                "kanban:\n"
                "  orchestrator_profile: orch_a\n"
                "plugins:\n"
                "  entries:\n"
                "    hermes-kanban-manual:\n"
                "      settings:\n"
                "        boards:\n"
                "          alpha:\n"
                "            orchestrator_profile: ghost_prof\n"
                "          gamma:\n"
                "            orchestrator_profile: orch_b\n",
            ),
            (
                "custom_profile",
                "kanban:\n"
                "  orchestrator_profile: orch_a\n"
                "plugins:\n"
                "  entries:\n"
                "    hermes-kanban-manual:\n"
                "      settings:\n"
                "        boards:\n"
                "          alpha:\n"
                "            orchestrator_profile: custom\n"
                "          gamma:\n"
                "            orchestrator_profile: orch_b\n",
            ),
            (
                "malformed_entry_scalar",
                "kanban:\n"
                "  orchestrator_profile: orch_a\n"
                "plugins:\n"
                "  entries:\n"
                "    hermes-kanban-manual:\n"
                "      settings:\n"
                "        boards:\n"
                "          alpha: orch_b\n"
                "          gamma:\n"
                "            orchestrator_profile: orch_b\n",
            ),
            (
                "malformed_missing_key",
                "kanban:\n"
                "  orchestrator_profile: orch_a\n"
                "plugins:\n"
                "  entries:\n"
                "    hermes-kanban-manual:\n"
                "      settings:\n"
                "        boards:\n"
                "          alpha:\n"
                "            other_key: orch_b\n"
                "          gamma:\n"
                "            orchestrator_profile: orch_b\n",
            ),
        ]
        for label, yaml_text in per_board_cases:
            self._write_yaml_live(self._hermes_home, yaml_text)
            res_bad = resolver.resolve("alpha")
            self.assertEqual(res_bad.status, "refused", f"{label}: {res_bad}")
            self.assertIsNone(res_bad.profile, label)
            self.assertIsNone(res_bad.source, label)
            self.assertEqual(res_bad.reason, "orchestrator_override_invalid", label)
            self.assertIsNotNone(res_bad.detail, label)
            assert res_bad.detail is not None
            self.assertIn("alpha", res_bad.detail, label)

            # Other boards MUST be unaffected!
            res_beta = resolver.resolve("beta")
            self.assertEqual(
                (res_beta.status, res_beta.profile, res_beta.source),
                ("mapped", "orch_a", "base"),
                f"{label}/beta: {res_beta}",
            )
            res_gamma = resolver.resolve("gamma")
            self.assertEqual(
                (res_gamma.status, res_gamma.profile, res_gamma.source),
                ("mapped", "orch_b", "override"),
                f"{label}/gamma: {res_gamma}",
            )

        # 3b. Invalid override — HYBRID whole-section void class:
        #     unknown slug, 'default' slug, non-mapping boards/settings, and hard-deleted board leftover.
        whole_void_cases: list[tuple[str, str, str]] = [
            (
                "unknown_board_slug",
                "kanban:\n"
                "  orchestrator_profile: orch_a\n"
                "plugins:\n"
                "  entries:\n"
                "    hermes-kanban-manual:\n"
                "      settings:\n"
                "        boards:\n"
                "          alpha:\n"
                "            orchestrator_profile: orch_b\n"
                "          typo_board:\n"
                "            orchestrator_profile: orch_a\n",
                "typo_board",
            ),
            (
                "default_board_slug",
                "kanban:\n"
                "  orchestrator_profile: orch_a\n"
                "plugins:\n"
                "  entries:\n"
                "    hermes-kanban-manual:\n"
                "      settings:\n"
                "        boards:\n"
                "          default:\n"
                "            orchestrator_profile: orch_b\n",
                "default",
            ),
            (
                "non_mapping_boards",
                "kanban:\n"
                "  orchestrator_profile: orch_a\n"
                "plugins:\n"
                "  entries:\n"
                "    hermes-kanban-manual:\n"
                "      settings:\n"
                "        boards:\n"
                "          - alpha\n",
                "boards",
            ),
            (
                "non_mapping_settings",
                "kanban:\n"
                "  orchestrator_profile: orch_a\n"
                "plugins:\n"
                "  entries:\n"
                "    hermes-kanban-manual:\n"
                "      settings: invalid_scalar\n",
                "settings",
            ),
        ]
        for label, yaml_text, expected_token in whole_void_cases:
            self._write_yaml_live(self._hermes_home, yaml_text)
            for slug in ("alpha", "beta", "gamma"):
                res = resolver.resolve(slug)
                self.assertEqual(res.status, "refused", f"{label}/{slug}: {res}")
                self.assertIsNone(res.profile, label)
                self.assertIsNone(res.source, label)
                self.assertEqual(res.reason, "orchestrator_override_invalid", f"{label}/{slug}")
                assert res.detail is not None
                self.assertIn(expected_token, res.detail, f"{label}: {res.detail!r}")

        # Hard-deleted board leftover entry voids the WHOLE section!
        self._write_yaml_live(
            self._hermes_home,
            "kanban:\n"
            "  orchestrator_profile: orch_a\n"
            "plugins:\n"
            "  entries:\n"
            "    hermes-kanban-manual:\n"
            "      settings:\n"
            "        boards:\n"
            "          doomed:\n"
            "            orchestrator_profile: orch_b\n"
            "          alpha:\n"
            "            orchestrator_profile: orch_b\n",
        )
        self.assertEqual(resolver.resolve("alpha").status, "mapped")
        kanban_db_boards.remove_board("doomed", archive=False)
        for slug in ("alpha", "beta", "gamma"):
            res_hd = resolver.resolve(slug)
            self.assertEqual(res_hd.status, "refused", f"hard-delete/{slug}: {res_hd}")
            self.assertEqual(res_hd.reason, "orchestrator_override_invalid", slug)
            assert res_hd.detail is not None
            self.assertIn("doomed", res_hd.detail)

        # 4. Base unset (omitted key -> DEFAULT_CONFIG '' MUST fail closed, never 'default'; valid override still maps).
        self._write_yaml_live(self._hermes_home, "model: {}\n")
        res_omitted = resolver.resolve("beta")
        self.assertEqual(res_omitted.status, "refused")
        self.assertEqual(res_omitted.reason, "orchestrator_base_unset")
        self.assertIsNone(res_omitted.profile)

        self._write_yaml_live(
            self._hermes_home,
            "kanban:\n"
            "  orchestrator_profile: \"   \"\n"
            "plugins:\n"
            "  entries:\n"
            "    hermes-kanban-manual:\n"
            "      settings:\n"
            "        boards:\n"
            "          alpha:\n"
            "            orchestrator_profile: orch_b\n",
        )
        res_unset_beta = resolver.resolve("beta")
        self.assertEqual(res_unset_beta.status, "refused")
        self.assertEqual(res_unset_beta.reason, "orchestrator_base_unset")
        res_unset_alpha = resolver.resolve("alpha")
        self.assertEqual(
            (res_unset_alpha.status, res_unset_alpha.profile, res_unset_alpha.source),
            ("mapped", "orch_b", "override"),
        )

        # 5. Live per-tick edits between resolves on the SAME resolver (zero reload, zero manual cache clear):
        #    Step A: base = orch_a.
        self._write_yaml_live(self._hermes_home, "kanban:\n  orchestrator_profile: orch_a\n")
        res_t1 = resolver.resolve("alpha")
        self.assertEqual((res_t1.status, res_t1.profile, res_t1.source), ("mapped", "orch_a", "base"))

        #    Step B: base changed -> orch_b.
        self._write_yaml_live(self._hermes_home, "kanban:\n  orchestrator_profile: orch_b\n")
        res_t2 = resolver.resolve("alpha")
        self.assertEqual((res_t2.status, res_t2.profile, res_t2.source), ("mapped", "orch_b", "base"))
        res_t2b = resolver.resolve("beta")
        self.assertEqual((res_t2b.status, res_t2b.profile, res_t2b.source), ("mapped", "orch_b", "base"))

        #    Step C: override added for alpha -> default.
        self._write_yaml_live(
            self._hermes_home,
            "kanban:\n"
            "  orchestrator_profile: orch_b\n"
            "plugins:\n"
            "  entries:\n"
            "    hermes-kanban-manual:\n"
            "      settings:\n"
            "        boards:\n"
            "          alpha:\n"
            "            orchestrator_profile: default\n",
        )
        res_t3a = resolver.resolve("alpha")
        self.assertEqual((res_t3a.status, res_t3a.profile, res_t3a.source), ("mapped", "default", "override"))
        res_t3b = resolver.resolve("beta")
        self.assertEqual((res_t3b.status, res_t3b.profile, res_t3b.source), ("mapped", "orch_b", "base"))

        #    Step D: override removed -> alpha returns to base orch_b.
        self._write_yaml_live(self._hermes_home, "kanban:\n  orchestrator_profile: orch_b\n")
        res_t4a = resolver.resolve("alpha")
        self.assertEqual((res_t4a.status, res_t4a.profile, res_t4a.source), ("mapped", "orch_b", "base"))

    def test_root_config_read_failure_fails_closed(self) -> None:
        """Detector (b): broken root YAML after a good read MUST fail closed (orchestrator_source_unreadable, never LKG) on BOTH fresh and cached read paths."""
        from hermes_cli import config as hconfig
        from hermes_cli.config_effective import load_root_config

        hp = _import_host_policy()
        resolver = hp.build_root_orchestrator_resolver()

        self._create_profile(
            "default",
            "kanban:\n"
            "  orchestrator_profile: orch_a\n"
            "plugins:\n"
            "  entries:\n"
            "    hermes-kanban-manual:\n"
            "      settings:\n"
            "        boards:\n"
            "          alpha:\n"
            "            orchestrator_profile: orch_b\n",
        )
        self._create_profile("orch_a")
        self._create_profile("orch_b")
        self._write_gateway_state(["default", "orch_a", "orch_b"])
        self._create_board("alpha")
        self._create_board("beta")

        # 1. One good read to populate LKG in _LAST_EXPANDED_CONFIG_BY_PATH and backups/config/*.good.*.
        good_a = resolver.resolve("alpha")
        good_b = resolver.resolve("beta")
        self.assertEqual((good_a.status, good_a.profile, good_a.source), ("mapped", "orch_b", "override"))
        self.assertEqual((good_b.status, good_b.profile, good_b.source), ("mapped", "orch_a", "base"))

        cfg_path = self._hermes_home / "config.yaml"
        self.assertIn(str(cfg_path), hconfig._LAST_EXPANDED_CONFIG_BY_PATH)

        # 2. Break YAML syntax without clearing any cache.
        self._write_yaml_live(cfg_path.parent, "kanban:\n  orchestrator_profile: [unterminated\n")

        # 2a. FRESH read path: proves _merge_user_config_into actually ran.
        with patch.object(
            hconfig,
            "_merge_user_config_into",
            wraps=hconfig._merge_user_config_into,
        ) as merge_spy:
            res_fresh = resolver.resolve("alpha")
            self.assertEqual(merge_spy.call_count, 1, "First broken read must take the fresh read path")
        self.assertEqual(res_fresh.status, "refused", res_fresh)
        self.assertEqual(res_fresh.reason, "orchestrator_source_unreadable", res_fresh)
        self.assertIsNone(res_fresh.profile)
        self.assertIsNone(res_fresh.source)

        # Confirm the broken file's fallback is now cached in _LOAD_CONFIG_CACHE.
        self.assertIn(str(cfg_path), hconfig._LOAD_CONFIG_CACHE)

        # 2b. CACHED read path (via copy_config -> copy.deepcopy):
        #     spy on _merge_user_config_into and assert zero calls (a side_effect exception would be swallowed by fail_closed=False).
        with patch.object(
            hconfig,
            "_merge_user_config_into",
            wraps=hconfig._merge_user_config_into,
        ) as cached_merge_spy:
            res_cached_a = resolver.resolve("alpha")
            res_cached_b = resolver.resolve("beta")
            raw_cached = load_root_config()
            self.assertEqual(
                cached_merge_spy.call_count,
                0,
                "Second broken read must hit the cached path, not re-parse",
            )

        for label, res in (("cached_alpha", res_cached_a), ("cached_beta", res_cached_b)):
            self.assertEqual(res.status, "refused", f"{label}: {res}")
            self.assertEqual(res.reason, "orchestrator_source_unreadable", label)
            self.assertIsNone(res.profile, label)
            self.assertIsNone(res.source, label)

        # Verify LKG data was indeed returned inside the native fallback mapping, and read_error survived deepcopy!
        self.assertTrue(hp.has_read_error(raw_cached), "Cached failed read must carry read_error")
        self.assertIsInstance(getattr(raw_cached, "read_error", None), Exception)
        self.assertEqual(raw_cached.get("kanban", {}).get("orchestrator_profile"), "orch_a")

        # 3. Second distinct failure mode: non-mapping YAML root -> fresh read directly + cached read.
        self._write_yaml_live(cfg_path.parent, "- not-a-mapping\n")
        with patch.object(
            hconfig,
            "_merge_user_config_into",
            wraps=hconfig._merge_user_config_into,
        ) as merge_spy2:
            raw_fresh_nonmap = load_root_config()
            self.assertEqual(merge_spy2.call_count, 1, "New broken edit must take the fresh read path")
        self.assertTrue(hp.has_read_error(raw_fresh_nonmap), "Fresh failed read must carry read_error")
        self.assertIsInstance(getattr(raw_fresh_nonmap, "read_error", None), Exception)
        self.assertEqual(raw_fresh_nonmap.get("kanban", {}).get("orchestrator_profile"), "orch_a")

        with patch.object(
            hconfig,
            "_merge_user_config_into",
            wraps=hconfig._merge_user_config_into,
        ) as cached_nonmap_spy:
            res_nonmap_cached = resolver.resolve("beta")
            self.assertEqual(
                cached_nonmap_spy.call_count,
                0,
                "Cached non-mapping read must not re-parse",
            )
        self.assertEqual(res_nonmap_cached.status, "refused")
        self.assertEqual(res_nonmap_cached.reason, "orchestrator_source_unreadable")
        self.assertIsNone(res_nonmap_cached.profile)

        # 4. Fixing root config.yaml recovers on the next resolve without reload.
        self._write_yaml_live(cfg_path.parent, "kanban:\n  orchestrator_profile: orch_b\n")
        res_recovered = resolver.resolve("alpha")
        self.assertEqual(
            (res_recovered.status, res_recovered.profile, res_recovered.source),
            ("mapped", "orch_b", "base"),
        )

    def test_root_source_ignores_ambient_and_nonroot_entries(self) -> None:
        """Detector (c): instance owned by `orch` reads default's values; orch's own settings.boards and kanban.orchestrator_profile, ctx.get_config, and env pins are ignored; owner scope is restored."""
        from hermes_constants import get_hermes_home

        hp = _import_host_policy()
        resolver = hp.build_root_orchestrator_resolver()

        self._publish_gateway_host()

        self._create_profile(
            "default",
            "plugins:\n"
            "  isolation: in_process\n"
            "  entries:\n"
            "    hermes-kanban-manual:\n"
            "      settings:\n"
            "        boards:\n"
            "          alpha:\n"
            "            orchestrator_profile: orch_b\n"
            "kanban:\n"
            "  orchestrator_profile: orch_a\n",
        )
        orch_home = self._create_profile(
            "orch",
            "kanban:\n"
            "  orchestrator_profile: decoy_p\n"
            "plugins:\n"
            "  isolation: in_process\n"
            "  entries:\n"
            "    hermes-kanban-manual:\n"
            "      settings:\n"
            "        boards:\n"
            "          alpha:\n"
            "            orchestrator_profile: decoy_p\n"
            "          beta:\n"
            "            orchestrator_profile: decoy_p\n"
            "        policy:\n"
            "          version: 2\n"
            "          boards:\n"
            "            - board: alpha\n"
            "              tenant: t_alpha\n"
            "              activity_tools: true\n",
        )
        self._create_profile("orch_a")
        self._create_profile("orch_b")
        self._create_profile("decoy_p", "kanban:\n  orchestrator_profile: decoy_p\n")
        self._create_profile("env_pin_p", "kanban:\n  orchestrator_profile: env_pin_p\n")
        self._write_gateway_state(["default", "orch", "orch_a", "orch_b", "decoy_p", "env_pin_p"])

        self._create_board("alpha")
        self._create_board("beta")

        ctx_orch = self._make_plugin_context(orch_home)
        with self._profile_scope(orch_home):
            scope_orch = hp.PluginScope.capture_at_register(ctx_orch)
            self.assertEqual(scope_orch.owner, "orch")
            self.assertTrue(scope_orch.scope_ok().ok)

            # ctx.get_config must never be touched by the orchestrator source adapter.
            with patch.object(
                ctx_orch,
                "get_config",
                side_effect=AssertionError("orchestrator source must not read ctx.get_config"),
            ):
                res_a = resolver.resolve("alpha")
                res_b = resolver.resolve("beta")

            self.assertEqual((res_a.status, res_a.profile, res_a.source), ("mapped", "orch_b", "override"))
            self.assertEqual((res_b.status, res_b.profile, res_b.source), ("mapped", "orch_a", "base"))

            # load_root_config()'s temporary root-scope bind restores owner scope afterwards.
            self.assertEqual(get_hermes_home().resolve(), orch_home.resolve())
            self.assertEqual(ctx_orch.profile_name, "orch")
            self.assertTrue(scope_orch.scope_ok().ok)

        # Env pins HERMES_PROFILE / HERMES_PROFILE_NAME set to another profile change NOTHING.
        with patch.dict(
            os.environ,
            {"HERMES_PROFILE": "env_pin_p", "HERMES_PROFILE_NAME": "decoy_p"},
            clear=False,
        ):
            with self._profile_scope(orch_home):
                res_pin_a = resolver.resolve("alpha")
                res_pin_b = resolver.resolve("beta")
                self.assertEqual((res_pin_a.status, res_pin_a.profile, res_pin_a.source), ("mapped", "orch_b", "override"))
                self.assertEqual((res_pin_b.status, res_pin_b.profile, res_pin_b.source), ("mapped", "orch_a", "base"))
                self.assertTrue(scope_orch.scope_ok().ok)

            with self._profile_scope(None):
                res_pin_def = resolver.resolve("beta")
                self.assertEqual((res_pin_def.status, res_pin_def.profile, res_pin_def.source), ("mapped", "orch_a", "base"))

            # When default's base is unset and default has no overrides, orch's decoy entries, env pins,
            # and snapshot decoys MUST NOT be used -> orchestrator_base_unset.
            self._write_yaml_live(self._hermes_home, "kanban:\n  orchestrator_profile: \"\"\n")
            decoy_snapshot = types.SimpleNamespace(
                board_identity="beta",
                tenant="t_beta",
                task=types.SimpleNamespace(id="t_1", assignee="decoy_p"),
                project_profile="env_pin_p",
                owner="orch",
            )
            with self._profile_scope(orch_home):
                res_unset = resolver.resolve("beta", board_snapshot=decoy_snapshot)
                self.assertEqual(res_unset.status, "refused")
                self.assertEqual(res_unset.reason, "orchestrator_base_unset")
                self.assertIsNone(res_unset.profile)
                self.assertTrue(scope_orch.scope_ok().ok)

    def test_orchestrator_source_compat_detectors_and_ast_hygiene(self) -> None:
        """Detector (d): compat detectors for load_root_config/RootConfigUnavailable, real native read_error, root-anchored profile_exists, plus AST hygiene checks."""
        from hermes_cli import config as hconfig
        from hermes_cli import config_effective
        from hermes_cli.config_backend import ConfigBackendUnavailable
        from hermes_cli import profiles

        hp = _import_host_policy()

        # 1. Compat detector for load_root_config / RootConfigUnavailable.
        self._create_profile("default", "kanban:\n  orchestrator_profile: orch_a\n")
        orch_home = self._create_profile("orch")
        self._create_profile("orch_a")
        self._write_gateway_state(["default", "orch", "orch_a"])
        self._create_board("alpha")

        self.assertEqual(hp.check_load_root_config_compat(), (True, "ok"))
        self.assertFalse(hp.check_load_root_config_compat(types.SimpleNamespace())[0])
        self.assertFalse(
            hp.check_load_root_config_compat(
                types.SimpleNamespace(load_root_config=lambda: {}, RootConfigUnavailable=object())
            )[0]
        )

        # RootConfigUnavailable raised -> orchestrator_source_unreadable (both patched and real host managed-worker path).
        resolver_default = hp.build_root_orchestrator_resolver()
        with patch.object(
            hp,
            "load_root_config",
            side_effect=config_effective.RootConfigUnavailable("worker cannot read root"),
        ):
            res_unavail = resolver_default.resolve("alpha")
        self.assertEqual(res_unavail.status, "refused")
        self.assertEqual(res_unavail.reason, "orchestrator_source_unreadable")
        assert res_unavail.detail is not None
        self.assertIn("RootConfigUnavailable", res_unavail.detail)

        # ConfigBackendUnavailable(SystemExit) raised -> orchestrator_source_unreadable (must not propagate SystemExit).
        with patch.object(
            hp,
            "load_root_config",
            side_effect=ConfigBackendUnavailable("backend down"),
        ):
            res_backend_unavail = resolver_default.resolve("alpha")
        self.assertEqual(res_backend_unavail.status, "refused")
        self.assertEqual(res_backend_unavail.reason, "orchestrator_source_unreadable")
        self.assertIsNone(res_backend_unavail.profile)
        assert res_backend_unavail.detail is not None
        self.assertIn("ConfigBackendUnavailable", res_backend_unavail.detail)

        # Real host RootConfigUnavailable from ConfigStore._run_root
        # when a managed worker snapshot is active under a named profile scope.
        with (
            self._profile_scope(orch_home),
            patch.object(hconfig, "_worker_config_snapshot", return_value={"kanban": {"orchestrator_profile": "orch_a"}}),
        ):
            with self.assertRaises(config_effective.RootConfigUnavailable):
                config_effective.load_root_config()
            res_real_unavail = resolver_default.resolve("alpha")
        self.assertEqual(res_real_unavail.status, "refused")
        self.assertEqual(res_real_unavail.reason, "orchestrator_source_unreadable")
        assert res_real_unavail.detail is not None
        self.assertIn("RootConfigUnavailable", res_real_unavail.detail)

        # 2. Compat detector for read_error attribute on a REAL native failed read (fresh + cached).
        good_raw = config_effective.load_root_config()
        self.assertFalse(hp.has_read_error(good_raw))
        self._write_yaml_live(self._hermes_home, "kanban:\n  orchestrator_profile: [broken\n")
        failed_fresh = config_effective.load_root_config()
        failed_cached = config_effective.load_root_config()
        self.assertTrue(hp.has_read_error(failed_fresh))
        self.assertTrue(hp.has_read_error(failed_cached))
        self.assertEqual(hp.check_read_error_attr_compat(failed_fresh), (True, "ok"))
        self.assertEqual(hp.check_read_error_attr_compat(failed_cached), (True, "ok"))
        self.assertFalse(hp.check_read_error_attr_compat({})[0])

        # 3. Compat detector for root-anchored profile_exists and native board_exists.
        #    Create a decoy nested profiles/<name> dir inside orch's home: root-anchored profile_exists MUST return False!
        fake_nested = orch_home / "profiles" / "nested_only"
        fake_nested.mkdir(parents=True, exist_ok=True, mode=0o700)
        (fake_nested / "config.yaml").write_text("model: {}\n", encoding="utf-8")

        with self._profile_scope(orch_home):
            self.assertEqual(hp.check_profile_exists_compat(), (True, "ok"))
            self.assertEqual(hp.check_board_exists_compat(), (True, "ok"))
            self.assertTrue(profiles.profile_exists("default"))
            self.assertTrue(profiles.profile_exists("orch"))
            self.assertTrue(profiles.profile_exists("orch_a"))
            self.assertFalse(profiles.profile_exists("nested_only"))
            self.assertFalse(profiles.profile_exists("../escape"))

            summary = hp.check_orchestrator_source_compat(sample_failed_mapping=failed_fresh)
            self.assertEqual(
                set(summary.keys()),
                {"load_root_config", "board_exists", "profile_exists", "served_profiles", "read_error_attr"},
            )
            for name, (ok, reason) in summary.items():
                self.assertTrue(ok, f"Orchestrator source compat check {name!r} failed: {reason}")

        self.assertFalse(hp.check_board_exists_compat(types.SimpleNamespace())[0])

        # 4. AST assertion over host_policy.py:
        #    every reference to load_root_config / RootConfigUnavailable is imported from
        #    hermes_cli.config_effective (published module) and from no other source;
        #    pure resolver functions stay free of file reads.
        src_path = Path(hp.__file__).resolve()
        self.assertEqual(src_path, REPO_ROOT / "host_policy.py")
        src = src_path.read_text(encoding="utf-8")
        self.assertNotIn("if __package__", src, "host_policy.py must use package-relative imports only")

        tree = ast.parse(src, filename=str(src_path))
        target_symbols = {"load_root_config", "RootConfigUnavailable"}
        imported_from_published: set[str] = set()
        config_effective_aliases: set[str] = set()

        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    bound = alias.asname or alias.name
                    self.assertNotIn(bound, target_symbols, f"Unexpected plain import of {bound!r}")
                    if alias.name == "hermes_cli.config_effective":
                        config_effective_aliases.add(bound)
            elif isinstance(node, ast.ImportFrom):
                if node.module in ("card_predicate", "episode_ledger", "handoff", "watchdog", "host_store", "host_board"):
                    self.assertGreater(node.level, 0, f"Sibling import must be package-relative: {node.module}")
                for alias in node.names:
                    bound = alias.asname or alias.name
                    if alias.name in target_symbols or bound in target_symbols:
                        self.assertEqual(
                            node.level,
                            0,
                            f"{alias.name} must be imported absolutely from hermes_cli.config_effective",
                        )
                        self.assertEqual(
                            node.module,
                            "hermes_cli.config_effective",
                            f"{alias.name} imported from non-published module {node.module!r}",
                        )
                        self.assertEqual(
                            alias.name,
                            bound,
                            f"{alias.name} must not be aliased to a different name",
                        )
                        imported_from_published.add(alias.name)
                    if alias.name == "config_effective":
                        self.assertEqual(node.level, 0)
                        self.assertEqual(
                            node.module,
                            "hermes_cli",
                            f"config_effective imported from unexpected module {node.module!r}",
                        )
                        config_effective_aliases.add(bound)
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                self.assertNotIn(
                    node.name,
                    target_symbols,
                    f"host_policy.py must not locally define {node.name!r}",
                )
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    for arg in (*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs):
                        self.assertNotIn(arg.arg, target_symbols, f"Parameter shadows {arg.arg!r}")
                    if node.args.vararg is not None:
                        self.assertNotIn(node.args.vararg.arg, target_symbols)
                    if node.args.kwarg is not None:
                        self.assertNotIn(node.args.kwarg.arg, target_symbols)
            elif isinstance(node, ast.Name):
                if node.id in target_symbols:
                    self.assertIsInstance(
                        node.ctx,
                        ast.Load,
                        f"host_policy.py must not rebind {node.id!r}",
                    )
            elif isinstance(node, ast.Attribute):
                if node.attr in target_symbols:
                    self.assertIsInstance(
                        node.value,
                        ast.Name,
                        f"Attribute access .{node.attr} must be on hermes_cli.config_effective alias",
                    )
                    assert isinstance(node.value, ast.Name)
                    self.assertIn(
                        node.value.id,
                        config_effective_aliases,
                        f"Attribute .{node.attr} accessed on non-published object {node.value.id!r}",
                    )

        self.assertEqual(
            imported_from_published,
            target_symbols,
            f"Both load_root_config and RootConfigUnavailable must be imported from hermes_cli.config_effective; got {imported_from_published!r}",
        )

        # Pure resolver functions must remain free of file reads and root-config I/O.
        pure_forbidden_names = {
            "load_root_config",
            "RootConfigUnavailable",
            "_config_effective",
            "_kanban_db",
            "open",
            "Path",
            "read_text",
            "read_bytes",
        }
        pure_nodes = [
            node
            for node in tree.body
            if (isinstance(node, ast.FunctionDef) and node.name == "resolve_board_orchestrator")
            or (isinstance(node, ast.ClassDef) and node.name == "BoardOrchestratorResolver")
        ]
        self.assertEqual(len(pure_nodes), 2, "Expected resolve_board_orchestrator and BoardOrchestratorResolver")
        for pure_node in pure_nodes:
            for sub in ast.walk(pure_node):
                if isinstance(sub, ast.Name):
                    self.assertNotIn(
                        sub.id,
                        pure_forbidden_names,
                        f"Pure resolver {pure_node.name} must not reference {sub.id!r}",
                    )
                elif isinstance(sub, ast.Attribute):
                    self.assertNotIn(
                        sub.attr,
                        pure_forbidden_names,
                        f"Pure resolver {pure_node.name} must not access .{sub.attr}",
                    )

    # ── settings:null and boards:null whole-section refusal tests ──────────

    def test_s7_p1_controls_absent_valid_and_non_null_non_mapping(self) -> None:
        """Controls on served base: absent settings/boards and valid mapping resolve normally; non-null non-mapping settings/boards refuse all boards with zero notifications."""
        import sqlite3
        from hermes_cli import config as hconfig
        from hermes_cli import config_effective
        from hermes_cli import kanban_db

        hp = _import_host_policy()
        drv_mod = importlib.import_module(f"{PKG_NAME}.host_driver")
        ho = importlib.import_module(f"{PKG_NAME}.handoff")
        wd = importlib.import_module(f"{PKG_NAME}.watchdog")

        self._publish_gateway_host()
        orch_a_policy_yaml = (
            "kanban:\n"
            "  dispatch_in_gateway: false\n"
            "  reconcile_orphans: false\n"
            "plugins:\n"
            "  isolation: in_process\n"
            "  entries:\n"
            "    hermes-kanban-manual:\n"
            "      settings:\n"
            "        policy:\n"
            "          version: 2\n"
            "          boards:\n"
            "            - board: alpha\n"
            "              tenant: t-alpha\n"
            "              activity_tools: true\n"
            "            - board: beta\n"
            "              tenant: t-beta\n"
            "              activity_tools: true\n"
            "          self_delivery:\n"
            "            origin:\n"
            "              platform: slack\n"
            "              chat_id: C-SYN-NULL\n"
        )
        self._create_profile("default", "kanban:\n  orchestrator_profile: orch_a\n")
        orch_a_home = self._create_profile("orch_a", orch_a_policy_yaml)
        self._create_profile("orch_b")
        self._write_gateway_state(["default", "orch_a", "orch_b"])
        self._create_board("alpha")
        self._create_board("beta")

        base_ts = 1_700_700_000
        for slug, tid, tenant in (("alpha", "t_a1000001", "t-alpha"), ("beta", "t_a1000002", "t-beta")):
            conn = sqlite3.connect(str(kanban_db.kanban_db_path(slug)))
            try:
                conn.execute(
                    """
                    INSERT INTO tasks (
                        id, title, status, assignee, tenant, current_run_id,
                        claim_lock, worker_pid, scheduled_until, goal_mode,
                        workflow_template_id, created_at, started_at
                    ) VALUES (?, ?, 'running', 'orch_a', ?, 1, 'manual:orch_a', NULL, NULL, 0, NULL, ?, ?)
                    """,
                    (tid, f"Task {tid}", tenant, base_ts, base_ts),
                )
                conn.execute(
                    """
                    INSERT INTO task_runs (
                        id, task_id, status, profile, claim_lock,
                        started_at, ended_at, outcome, worker_pid
                    ) VALUES (1, ?, 'running', 'orch_a', 'manual:orch_a', ?, NULL, NULL, NULL)
                    """,
                    (tid, base_ts),
                )
                conn.commit()
            finally:
                conn.close()

        resolver = hp.build_root_orchestrator_resolver()
        cfg_path = self._hermes_home / "config.yaml"

        # Control 1: absent settings -> maps both boards to served base orch_a.
        with self.subTest(control="absent_settings"):
            self._write_yaml_live(
                self._hermes_home,
                "kanban:\n"
                "  orchestrator_profile: orch_a\n"
                "plugins:\n"
                "  entries:\n"
                "    hermes-kanban-manual: {}\n",
            )
            raw_entry = hconfig.read_user_config_raw(cfg_path)["plugins"]["entries"]["hermes-kanban-manual"]
            eff_entry = config_effective.load_root_config()["plugins"]["entries"]["hermes-kanban-manual"]
            self.assertNotIn("settings", raw_entry)
            self.assertNotIn("settings", eff_entry)
            for slug in ("alpha", "beta"):
                res = resolver.resolve(slug)
                self.assertEqual((res.status, res.profile, res.source, res.reason), ("mapped", "orch_a", "base", "ok"))

        # Control 2: absent boards (empty settings mapping) -> maps both boards to served base orch_a.
        with self.subTest(control="absent_boards"):
            self._write_yaml_live(
                self._hermes_home,
                "kanban:\n"
                "  orchestrator_profile: orch_a\n"
                "plugins:\n"
                "  entries:\n"
                "    hermes-kanban-manual:\n"
                "      settings: {}\n",
            )
            raw_settings = hconfig.read_user_config_raw(cfg_path)["plugins"]["entries"]["hermes-kanban-manual"]["settings"]
            eff_settings = config_effective.load_root_config()["plugins"]["entries"]["hermes-kanban-manual"]["settings"]
            self.assertEqual(raw_settings, {})
            self.assertEqual(eff_settings, {})
            self.assertNotIn("boards", eff_settings)
            for slug in ("alpha", "beta"):
                res = resolver.resolve(slug)
                self.assertEqual((res.status, res.profile, res.source, res.reason), ("mapped", "orch_a", "base", "ok"))

        # Control 3: valid boards mapping -> alpha uses override orch_b, beta uses served base orch_a.
        with self.subTest(control="valid_boards_mapping"):
            self._write_yaml_live(
                self._hermes_home,
                "kanban:\n"
                "  orchestrator_profile: orch_a\n"
                "plugins:\n"
                "  entries:\n"
                "    hermes-kanban-manual:\n"
                "      settings:\n"
                "        boards:\n"
                "          alpha:\n"
                "            orchestrator_profile: orch_b\n",
            )
            eff_boards = config_effective.load_root_config()["plugins"]["entries"]["hermes-kanban-manual"]["settings"]["boards"]
            self.assertEqual(eff_boards, {"alpha": {"orchestrator_profile": "orch_b"}})
            res_a = resolver.resolve("alpha")
            res_b = resolver.resolve("beta")
            self.assertEqual((res_a.status, res_a.profile, res_a.source, res_a.reason), ("mapped", "orch_b", "override", "ok"))
            self.assertEqual((res_b.status, res_b.profile, res_b.source, res_b.reason), ("mapped", "orch_a", "base", "ok"))

        # Controls 4 & 5: non-null non-mapping settings / boards refuse BOTH boards with zero notifications.
        for label, yaml_text, offending_key in (
            (
                "non_null_non_mapping_settings",
                "kanban:\n"
                "  orchestrator_profile: orch_a\n"
                "plugins:\n"
                "  entries:\n"
                "    hermes-kanban-manual:\n"
                "      settings: invalid_scalar\n",
                "settings",
            ),
            (
                "non_null_non_mapping_boards",
                "kanban:\n"
                "  orchestrator_profile: orch_a\n"
                "plugins:\n"
                "  entries:\n"
                "    hermes-kanban-manual:\n"
                "      settings:\n"
                "        boards:\n"
                "          - alpha\n",
                "boards",
            ),
        ):
            with self.subTest(control=label):
                self._write_yaml_live(self._hermes_home, yaml_text)
                for slug in ("alpha", "beta"):
                    res = resolver.resolve(slug)
                    self.assertEqual(res.status, "refused", (label, slug, res))
                    self.assertIsNone(res.profile)
                    self.assertIsNone(res.source)
                    self.assertEqual(res.reason, "orchestrator_override_invalid")
                    self.assertIn(offending_key, res.detail or "")

                deliveries: list[tuple[str, str, str]] = []
                clock = ho.SyntheticClock(base_ts + 1200)
                ctx_orch_a = self._make_plugin_context(orch_a_home)
                with self._profile_scope(orch_a_home):
                    scope_a = hp.PluginScope.capture_at_register(ctx_orch_a)
                    eng = drv_mod.HostDriverEngine(
                        scope=scope_a,
                        orchestrator_resolver=hp.build_root_orchestrator_resolver(),
                        clock=clock.now,
                        dispatcher_guard=lambda: (True, "ok"),
                        route_resolver=lambda expected_assignee, b, t, tid, rid: wd.VerifiedAssigneeRoute(
                            assignee_id=expected_assignee, route_id="self", channel="inject", authority_verified=True
                        ),
                        delivery_sink=lambda req: (
                            deliveries.append((req.board_identity, req.task_id, req.kind)),
                            wd.DeliveryOutcome(
                                status="accepted",
                                receipt_id="a" * 64,
                                send_nonce=req.send_nonce,
                                proven_non_send=False,
                                reason="ok",
                                live_receipt=True,
                            ),
                        )[1],
                    )
                    try:
                        tick = eng.run_boards()
                    finally:
                        eng.shutdown(blocking=True)
                self.assertTrue(tick["ok"], tick)
                self.assertEqual(deliveries, [], f"{label} sent notifications despite invalid section: {deliveries}")
                for slug in ("alpha", "beta"):
                    brep = tick["boards"][slug]
                    self.assertFalse(brep["held"], (label, slug, brep))
                    self.assertEqual(brep["reason"], "orchestrator_override_invalid", (label, slug, brep))
                    self.assertIn(offending_key, brep.get("orchestrator_detail") or "", (label, slug, brep))

    def test_s7_p1_settings_null_preserves_input_and_refuses_whole_section(self) -> None:
        """settings:null on served base is preserved by effective config loader and must refuse the whole section across all boards with zero notifications."""
        import sqlite3
        from hermes_cli import config as hconfig
        from hermes_cli import config_effective
        from hermes_cli import kanban_db

        hp = _import_host_policy()
        drv_mod = importlib.import_module(f"{PKG_NAME}.host_driver")
        ho = importlib.import_module(f"{PKG_NAME}.handoff")
        wd = importlib.import_module(f"{PKG_NAME}.watchdog")

        self._publish_gateway_host()
        orch_a_policy_yaml = (
            "kanban:\n"
            "  dispatch_in_gateway: false\n"
            "  reconcile_orphans: false\n"
            "plugins:\n"
            "  isolation: in_process\n"
            "  entries:\n"
            "    hermes-kanban-manual:\n"
            "      settings:\n"
            "        policy:\n"
            "          version: 2\n"
            "          boards:\n"
            "            - board: alpha\n"
            "              tenant: t-alpha\n"
            "              activity_tools: true\n"
            "            - board: beta\n"
            "              tenant: t-beta\n"
            "              activity_tools: true\n"
            "          self_delivery:\n"
            "            origin:\n"
            "              platform: slack\n"
            "              chat_id: C-SYN-NULL\n"
        )
        root_yaml = (
            "kanban:\n"
            "  orchestrator_profile: orch_a\n"
            "plugins:\n"
            "  entries:\n"
            "    hermes-kanban-manual:\n"
            "      settings: null\n"
        )
        self._create_profile("default", root_yaml)
        orch_a_home = self._create_profile("orch_a", orch_a_policy_yaml)
        self._create_profile("orch_b")
        self._write_gateway_state(["default", "orch_a", "orch_b"])
        self._create_board("alpha")
        self._create_board("beta")

        base_ts = 1_700_700_000
        for slug, tid, tenant in (("alpha", "t_b1000001", "t-alpha"), ("beta", "t_b1000002", "t-beta")):
            conn = sqlite3.connect(str(kanban_db.kanban_db_path(slug)))
            try:
                conn.execute(
                    """
                    INSERT INTO tasks (
                        id, title, status, assignee, tenant, current_run_id,
                        claim_lock, worker_pid, scheduled_until, goal_mode,
                        workflow_template_id, created_at, started_at
                    ) VALUES (?, ?, 'running', 'orch_a', ?, 1, 'manual:orch_a', NULL, NULL, 0, NULL, ?, ?)
                    """,
                    (tid, f"Task {tid}", tenant, base_ts, base_ts),
                )
                conn.execute(
                    """
                    INSERT INTO task_runs (
                        id, task_id, status, profile, claim_lock,
                        started_at, ended_at, outcome, worker_pid
                    ) VALUES (1, ?, 'running', 'orch_a', 'manual:orch_a', ?, NULL, NULL, NULL)
                    """,
                    (tid, base_ts),
                )
                conn.commit()
            finally:
                conn.close()

        # Gather ALL observations before discriminating assertions (distinguishing loader vs resolver).
        cfg_path = self._hermes_home / "config.yaml"
        raw_cfg = hconfig.read_user_config_raw(cfg_path)
        eff_cfg = config_effective.load_root_config()
        raw_entry = ((raw_cfg.get("plugins") or {}).get("entries") or {}).get("hermes-kanban-manual")
        eff_entry = ((eff_cfg.get("plugins") or {}).get("entries") or {}).get("hermes-kanban-manual")
        raw_has_settings = isinstance(raw_entry, dict) and "settings" in raw_entry
        raw_settings_val = raw_entry.get("settings") if isinstance(raw_entry, dict) else "<missing_entry>"
        eff_has_settings = isinstance(eff_entry, dict) and "settings" in eff_entry
        eff_settings_val = eff_entry.get("settings") if isinstance(eff_entry, dict) else "<missing_entry>"

        in_mem_cfg = {
            "kanban": {"orchestrator_profile": "orch_a"},
            "plugins": {"entries": {"hermes-kanban-manual": {"settings": None}}},
        }
        pure_results = {
            slug: hp.resolve_board_orchestrator(
                slug,
                root_config=in_mem_cfg,
                board_exists=lambda s: s in ("alpha", "beta"),
                profile_exists=lambda p: p in ("default", "orch_a", "orch_b"),
                served_profiles=("default", "orch_a", "orch_b"),
            )
            for slug in ("alpha", "beta")
        }
        resolver = hp.build_root_orchestrator_resolver()
        root_results = {slug: resolver.resolve(slug) for slug in ("alpha", "beta")}

        deliveries: list[tuple[str, str, str]] = []
        clock = ho.SyntheticClock(base_ts + 1200)
        ctx_orch_a = self._make_plugin_context(orch_a_home)
        with self._profile_scope(orch_a_home):
            scope_a = hp.PluginScope.capture_at_register(ctx_orch_a)
            eng = drv_mod.HostDriverEngine(
                scope=scope_a,
                orchestrator_resolver=hp.build_root_orchestrator_resolver(),
                clock=clock.now,
                dispatcher_guard=lambda: (True, "ok"),
                route_resolver=lambda expected_assignee, b, t, tid, rid: wd.VerifiedAssigneeRoute(
                    assignee_id=expected_assignee, route_id="self", channel="inject", authority_verified=True
                ),
                delivery_sink=lambda req: (
                    deliveries.append((req.board_identity, req.task_id, req.kind)),
                    wd.DeliveryOutcome(
                        status="accepted",
                        receipt_id="a" * 64,
                        send_nonce=req.send_nonce,
                        proven_non_send=False,
                        reason="ok",
                        live_receipt=True,
                    ),
                )[1],
            )
            self.addCleanup(eng.shutdown, blocking=True)
            tick = eng.run_boards()

        board_summary = {
            slug: {
                "held": tick["boards"][slug].get("held"),
                "reason": tick["boards"][slug].get("reason"),
                "orchestrator": tick["boards"][slug].get("orchestrator"),
                "orchestrator_source": tick["boards"][slug].get("orchestrator_source"),
                "orchestrator_detail": tick["boards"][slug].get("orchestrator_detail"),
            }
            for slug in ("alpha", "beta")
        }
        obs = (
            f"raw_has_settings={raw_has_settings} raw_settings={raw_settings_val!r} "
            f"eff_has_settings={eff_has_settings} eff_settings={eff_settings_val!r} "
            f"pure={pure_results!r} root={root_results!r} "
            f"deliveries={deliveries!r} driver_boards={board_summary!r}"
        )

        # 1. Input preservation by loader (must hold regardless of resolver behavior).
        self.assertTrue(raw_has_settings, obs)
        self.assertIsNone(raw_settings_val, obs)
        self.assertTrue(eff_has_settings, obs)
        self.assertIsNone(eff_settings_val, obs)

        # 2. Discriminating contract assertions (whole-section refusal across boards).
        for slug in ("alpha", "beta"):
            p_res = pure_results[slug]
            self.assertEqual(p_res.status, "refused", f"pure[{slug}] must refuse settings:null; {obs}")
            self.assertIsNone(p_res.profile, obs)
            self.assertIsNone(p_res.source, obs)
            self.assertEqual(p_res.reason, "orchestrator_override_invalid", obs)
            self.assertIn("settings", p_res.detail or "", obs)

            r_res = root_results[slug]
            self.assertEqual(r_res.status, "refused", f"root[{slug}] must refuse settings:null; {obs}")
            self.assertIsNone(r_res.profile, obs)
            self.assertIsNone(r_res.source, obs)
            self.assertEqual(r_res.reason, "orchestrator_override_invalid", obs)
            self.assertIn("settings", r_res.detail or "", obs)

        self.assertEqual(deliveries, [], f"settings:null must produce zero notifications across boards; {obs}")
        for slug in ("alpha", "beta"):
            brep = tick["boards"][slug]
            self.assertFalse(brep["held"], obs)
            self.assertEqual(brep["reason"], "orchestrator_override_invalid", obs)
            self.assertIn("settings", brep.get("orchestrator_detail") or "", obs)

    def test_s7_p1_boards_null_preserves_input_and_refuses_whole_section(self) -> None:
        """boards:null on served base is preserved by effective config loader and must refuse the whole section across all boards with zero notifications."""
        import sqlite3
        from hermes_cli import config as hconfig
        from hermes_cli import config_effective
        from hermes_cli import kanban_db

        hp = _import_host_policy()
        drv_mod = importlib.import_module(f"{PKG_NAME}.host_driver")
        ho = importlib.import_module(f"{PKG_NAME}.handoff")
        wd = importlib.import_module(f"{PKG_NAME}.watchdog")

        self._publish_gateway_host()
        orch_a_policy_yaml = (
            "kanban:\n"
            "  dispatch_in_gateway: false\n"
            "  reconcile_orphans: false\n"
            "plugins:\n"
            "  isolation: in_process\n"
            "  entries:\n"
            "    hermes-kanban-manual:\n"
            "      settings:\n"
            "        policy:\n"
            "          version: 2\n"
            "          boards:\n"
            "            - board: alpha\n"
            "              tenant: t-alpha\n"
            "              activity_tools: true\n"
            "            - board: beta\n"
            "              tenant: t-beta\n"
            "              activity_tools: true\n"
            "          self_delivery:\n"
            "            origin:\n"
            "              platform: slack\n"
            "              chat_id: C-SYN-NULL\n"
        )
        root_yaml = (
            "kanban:\n"
            "  orchestrator_profile: orch_a\n"
            "plugins:\n"
            "  entries:\n"
            "    hermes-kanban-manual:\n"
            "      settings:\n"
            "        boards: null\n"
        )
        self._create_profile("default", root_yaml)
        orch_a_home = self._create_profile("orch_a", orch_a_policy_yaml)
        self._create_profile("orch_b")
        self._write_gateway_state(["default", "orch_a", "orch_b"])
        self._create_board("alpha")
        self._create_board("beta")

        base_ts = 1_700_700_000
        for slug, tid, tenant in (("alpha", "t_c1000001", "t-alpha"), ("beta", "t_c1000002", "t-beta")):
            conn = sqlite3.connect(str(kanban_db.kanban_db_path(slug)))
            try:
                conn.execute(
                    """
                    INSERT INTO tasks (
                        id, title, status, assignee, tenant, current_run_id,
                        claim_lock, worker_pid, scheduled_until, goal_mode,
                        workflow_template_id, created_at, started_at
                    ) VALUES (?, ?, 'running', 'orch_a', ?, 1, 'manual:orch_a', NULL, NULL, 0, NULL, ?, ?)
                    """,
                    (tid, f"Task {tid}", tenant, base_ts, base_ts),
                )
                conn.execute(
                    """
                    INSERT INTO task_runs (
                        id, task_id, status, profile, claim_lock,
                        started_at, ended_at, outcome, worker_pid
                    ) VALUES (1, ?, 'running', 'orch_a', 'manual:orch_a', ?, NULL, NULL, NULL)
                    """,
                    (tid, base_ts),
                )
                conn.commit()
            finally:
                conn.close()

        # Gather ALL observations before discriminating assertions (distinguishing loader vs resolver).
        cfg_path = self._hermes_home / "config.yaml"
        raw_cfg = hconfig.read_user_config_raw(cfg_path)
        eff_cfg = config_effective.load_root_config()
        raw_settings = (((raw_cfg.get("plugins") or {}).get("entries") or {}).get("hermes-kanban-manual") or {}).get("settings")
        eff_settings = (((eff_cfg.get("plugins") or {}).get("entries") or {}).get("hermes-kanban-manual") or {}).get("settings")
        raw_has_boards = isinstance(raw_settings, dict) and "boards" in raw_settings
        raw_boards_val = raw_settings.get("boards") if isinstance(raw_settings, dict) else "<missing_settings>"
        eff_has_boards = isinstance(eff_settings, dict) and "boards" in eff_settings
        eff_boards_val = eff_settings.get("boards") if isinstance(eff_settings, dict) else "<missing_settings>"

        in_mem_cfg = {
            "kanban": {"orchestrator_profile": "orch_a"},
            "plugins": {"entries": {"hermes-kanban-manual": {"settings": {"boards": None}}}},
        }
        pure_results = {
            slug: hp.resolve_board_orchestrator(
                slug,
                root_config=in_mem_cfg,
                board_exists=lambda s: s in ("alpha", "beta"),
                profile_exists=lambda p: p in ("default", "orch_a", "orch_b"),
                served_profiles=("default", "orch_a", "orch_b"),
            )
            for slug in ("alpha", "beta")
        }
        resolver = hp.build_root_orchestrator_resolver()
        root_results = {slug: resolver.resolve(slug) for slug in ("alpha", "beta")}

        deliveries: list[tuple[str, str, str]] = []
        clock = ho.SyntheticClock(base_ts + 1200)
        ctx_orch_a = self._make_plugin_context(orch_a_home)
        with self._profile_scope(orch_a_home):
            scope_a = hp.PluginScope.capture_at_register(ctx_orch_a)
            eng = drv_mod.HostDriverEngine(
                scope=scope_a,
                orchestrator_resolver=hp.build_root_orchestrator_resolver(),
                clock=clock.now,
                dispatcher_guard=lambda: (True, "ok"),
                route_resolver=lambda expected_assignee, b, t, tid, rid: wd.VerifiedAssigneeRoute(
                    assignee_id=expected_assignee, route_id="self", channel="inject", authority_verified=True
                ),
                delivery_sink=lambda req: (
                    deliveries.append((req.board_identity, req.task_id, req.kind)),
                    wd.DeliveryOutcome(
                        status="accepted",
                        receipt_id="a" * 64,
                        send_nonce=req.send_nonce,
                        proven_non_send=False,
                        reason="ok",
                        live_receipt=True,
                    ),
                )[1],
            )
            self.addCleanup(eng.shutdown, blocking=True)
            tick = eng.run_boards()

        board_summary = {
            slug: {
                "held": tick["boards"][slug].get("held"),
                "reason": tick["boards"][slug].get("reason"),
                "orchestrator": tick["boards"][slug].get("orchestrator"),
                "orchestrator_source": tick["boards"][slug].get("orchestrator_source"),
                "orchestrator_detail": tick["boards"][slug].get("orchestrator_detail"),
            }
            for slug in ("alpha", "beta")
        }
        obs = (
            f"raw_has_boards={raw_has_boards} raw_boards={raw_boards_val!r} "
            f"eff_has_boards={eff_has_boards} eff_boards={eff_boards_val!r} "
            f"pure={pure_results!r} root={root_results!r} "
            f"deliveries={deliveries!r} driver_boards={board_summary!r}"
        )

        # 1. Input preservation by loader (must hold regardless of resolver behavior).
        self.assertTrue(raw_has_boards, obs)
        self.assertIsNone(raw_boards_val, obs)
        self.assertTrue(eff_has_boards, obs)
        self.assertIsNone(eff_boards_val, obs)

        # 2. Discriminating contract assertions (whole-section refusal across boards).
        for slug in ("alpha", "beta"):
            p_res = pure_results[slug]
            self.assertEqual(p_res.status, "refused", f"pure[{slug}] must refuse boards:null; {obs}")
            self.assertIsNone(p_res.profile, obs)
            self.assertIsNone(p_res.source, obs)
            self.assertEqual(p_res.reason, "orchestrator_override_invalid", obs)
            self.assertIn("boards", p_res.detail or "", obs)

            r_res = root_results[slug]
            self.assertEqual(r_res.status, "refused", f"root[{slug}] must refuse boards:null; {obs}")
            self.assertIsNone(r_res.profile, obs)
            self.assertIsNone(r_res.source, obs)
            self.assertEqual(r_res.reason, "orchestrator_override_invalid", obs)
            self.assertIn("boards", r_res.detail or "", obs)

        self.assertEqual(deliveries, [], f"boards:null must produce zero notifications across boards; {obs}")
        for slug in ("alpha", "beta"):
            brep = tick["boards"][slug]
            self.assertFalse(brep["held"], obs)
            self.assertEqual(brep["reason"], "orchestrator_override_invalid", obs)
            self.assertIn("boards", brep.get("orchestrator_detail") or "", obs)


if __name__ == "__main__":
    unittest.main()
