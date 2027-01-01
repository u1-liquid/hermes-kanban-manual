"""Exercise the stock plugin loader and first connected watchdog scan offline."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import unittest

import test_host_driver as fixtures


PLUGIN = "hermes-kanban-manual"
PRIVATE = {"platform": "slack", "chat_id": "D00000001", "profile": "syn-orch"}


class InternalReminderTests(unittest.TestCase):
    def setUp(self):
        self.env = fixtures.HostDriverTests()
        self.addCleanup(self.env.doCleanups)
        self.env.setUp()
        self.env._create_profile("default", orchestrator_profile="syn-orch")
        self.env._create_profile("syn-worker")
        self.env._write_gateway_state(["default", "syn-orch", "syn-worker"])
        board = self.env._create_board("board-wire")
        self.status = board / PLUGIN / "scan-status.json"
        self.env._insert_running_card(
            "board-wire", task_id="t_aa550001", assignee="syn-worker", tenant="t-wire"
        )
        self.attempts = []

    def load(self, origin=None):
        from hermes_cli import plugins, plugins_manifest

        policy = {"version": 2, "boards": [
            {"board": "board-wire", "tenant": "t-wire", "activity_tools": True}
        ]}
        if origin is not None:
            policy["self_delivery"] = {"origin": origin}
        entry = {"allow_gateway_injection": True, "settings": {"policy": policy}}
        self.env._write_config("syn-orch", json.dumps({
            "plugins": {"isolation": "in_process", "entries": {PLUGIN: entry}},
            "kanban": {"dispatch_in_gateway": False, "reconcile_orphans": False},
        }))
        self.enterContext(self.env._enter_profile("syn-orch"))
        self.manager = plugins.get_plugin_manager()

        def refuse_injection(**request):
            self.attempts.append(request)
            return False

        self.manager.set_gateway_message_injector(self, refuse_injection)
        self.addCleanup(self.manager.clear_gateway_message_injector, self)
        self.addCleanup(self.manager.unload)
        root = fixtures.REPO_ROOT
        manifest = plugins_manifest.parse_manifest_file(root / "plugin.yaml", root, "user", "")
        self.assertIsNotNone(manifest)
        ctx = plugins.PluginContext(manifest, self.manager)
        self.assertEqual(ctx.process_role(), "gateway")
        self.assertTrue(ctx._gateway_injection_allowed())
        self.assertEqual(ctx.get_config("policy"), policy)
        self.manager._load_plugin(manifest)
        loaded = self.manager._plugins[PLUGIN]
        self.assertTrue(loaded.enabled, loaded.error)
        self.assertEqual(Path(loaded.module.__file__).resolve(), root / "__init__.py")
        self.assertCountEqual(loaded.tools_registered, manifest.provides_tools)
        return [factory for factory, name in self.manager.get_platform_handler_factories("slack")
                if name == PLUGIN]

    async def connect(self, factories):
        loop = asyncio.get_running_loop()
        loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
        adapter = fixtures._FakeAdapter()
        for factory in factories:
            factory(None, adapter)
            factory(None, adapter)
        runners = [t for t in asyncio.all_tasks() if t.get_name() == "kmw-runner"]
        self.assertEqual(
            (len(factories), len(runners)), (1, 1),
            f"loader={self.manager._load_plugin.__code__.co_filename}, "
            f"platforms={list(self.manager._platform_handler_factories)}",
        )
        try:
            # Queue the status read behind the immediate scan on the same worker.
            started = asyncio.Event()
            loop.call_soon(started.set)
            await started.wait()
            status = json.loads(await asyncio.to_thread(self.status.read_text))
            self.assertEqual(status["orchestrator"], "syn-orch")
        finally:
            self.manager.unload()
            await asyncio.wait(runners, timeout=5)
            self.assertTrue(runners[0].done())
            if not runners[0].cancelled():
                runners[0].result()

    def test_without_dm_connect_starts_scan_without_guessing_destination(self):
        asyncio.run(self.connect(self.load()))
        self.assertEqual(self.attempts, [])

    def test_private_origin_reaches_injector(self):
        asyncio.run(self.connect(self.load(PRIVATE)))
        self.assertEqual(len(self.attempts), 1)
        self.assertEqual(self.attempts[0]["origin"], PRIVATE)
        self.assertTrue(self.attempts[0]["content"].startswith("KMW-CHECK/2 kind=stale "))

    def test_malformed_origin_refused(self):
        self.assertEqual(self.load(dict(PRIVATE, chat_id="")), [])
        self.assertFalse(any(self.manager._platform_handler_factories.values()))
        self.assertEqual(self.attempts, [])

    def test_foreign_origin_refused(self):
        self.assertEqual(self.load(dict(PRIVATE, profile="syn-worker")), [])
        self.assertFalse(any(self.manager._platform_handler_factories.values()))
        self.assertEqual(self.attempts, [])
