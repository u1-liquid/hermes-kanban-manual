"""Host-adapter tests for host_delivery.py (in-process delivery, local guard, receipt observer).

Fixture rules:
- Isolated per-test TMPDIR root with `default`, `orch`, `assignee`, `recipient`, and `other`.
- Served sets via `gateway_state.json` in the isolated process home.
- Owner scopes entered ONLY via `hermes_constants.set_hermes_home_override` (never per-profile env pins).
- Real per-home `PluginManager` / `PluginContext` via `hermes_cli.plugins.get_plugin_manager()`.
- Real `publish_gateway_message_host` + isolated host's real `GatewayPluginInjectionMixin._schedule_plugin_message_injection`
  (with real `_plugin_origin_source`, `_plugin_origin_admissible`, `_dispatch_plugin_origin_injection`,
  `_served_profile_for_home`).
- Real `AIAgent.run_conversation` turns driven against an in-process loopback (127.0.0.1 only)
  scripted OpenAI-compatible HTTP stub, recording every model input independently by profile.
- Never touches real HOME, never starts a real gateway, no non-loopback network.
"""

from __future__ import annotations

import ast
import asyncio
from contextlib import contextmanager
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib
import importlib.util
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest.mock import patch


REPO_ROOT = Path(__file__).resolve().parents[2]
PKG_NAME = "hermes_kanban_manual_local_receipt"
BASE_TS = 1_700_700_000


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
    import hermes_logging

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
    hermes_logging._reset_queued_handlers()
    hermes_logging._logging_initialized = False


def _file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    h.update(path.read_bytes())
    return h.hexdigest()


class _LoopbackOpenAIStub:
    """In-process 127.0.0.1 OpenAI-compatible Chat Completions HTTP server for real AIAgent turns."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.mode: str = "echo_receipt"
        self.requests: list[dict] = []
        self.custom_handler = None
        self.on_request = None
        stub = self

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                del format, args

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length) if length > 0 else b"{}"
                try:
                    body = json.loads(raw.decode("utf-8"))
                except Exception:
                    body = {}
                # Identify which profile's agent hit this stub via model name ("stub:<profile>").
                model_name = str(body.get("model") or "")
                profile_tag = (
                    model_name.split(":", 1)[1]
                    if model_name.startswith("stub:")
                    else model_name
                )
                messages = body.get("messages") or []
                user_texts = [
                    m.get("content", "")
                    for m in messages
                    if isinstance(m, dict) and m.get("role") == "user"
                ]
                joined_user = "\n".join(str(x) for x in user_texts)

                with stub._lock:
                    stub.requests.append(
                        {
                            "path": self.path,
                            "profile": profile_tag,
                            "model": model_name,
                            "messages": messages,
                            "user_text": joined_user,
                        }
                    )
                    mode = stub.mode
                    custom = stub.custom_handler
                    on_req = stub.on_request

                if on_req is not None:
                    on_req(profile_tag, joined_user, body)

                if custom is not None:
                    status_code, resp_obj = custom(profile_tag, joined_user, body)
                    is_stream = False
                elif mode == "http_400":
                    status_code = 400
                    resp_obj = {"error": {"message": "simulated provider failure", "type": "server_error"}}
                    is_stream = False
                else:
                    m = re.search(r"KMW-RECEIPT/2 ([0-9a-f]{64})", joined_user)
                    receipt_hex = m.group(1) if m else None
                    check = re.search(r'board=(\S+) task_id=(\S+) run_id=(\d+) assignee=', joined_user)
                    tool_result = next((m for m in messages if m.get('role') == 'tool'), None)
                    if mode == 'inspect':
                        content = 'Status checked.' if tool_result else 'Ordinary reply.'
                    elif mode == "echo_receipt" and receipt_hex:
                        content = f"Inspected card.\nKMW-RECEIPT/2 {receipt_hex}"
                    elif mode == "missing_receipt":
                        content = "Inspected card; no receipt line included."
                    elif mode == "duplicate_receipt" and receipt_hex:
                        content = f"KMW-RECEIPT/2 {receipt_hex}\nKMW-RECEIPT/2 {receipt_hex}"
                    elif mode == "altered_receipt" and receipt_hex:
                        flipped = ("0" if receipt_hex[0] != "0" else "1") + receipt_hex[1:]
                        content = f"Inspected card.\nKMW-RECEIPT/2 {flipped}"
                    else:
                        content = "No check context found."
                    status_code = 200
                    is_stream = bool(body.get("stream"))
                    resp_obj = {
                        "id": "chatcmpl-stub",
                        "object": "chat.completion",
                        "created": 1700700000,
                        "model": model_name or "stub",
                        "choices": [
                            {
                                "index": 0,
                                "message": {"role": "assistant", "content": content},
                                "finish_reason": "stop",
                            }
                        ],
                        "usage": {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20},
                    }

                if mode == 'inspect' and check and not tool_result:
                    call = {'id': 'call_status', 'type': 'function', 'function': {
                        'name': 'kanban_show', 'arguments': json.dumps({'board': check[1], 'task_id': check[2]})}}
                    resp_obj['choices'][0].update(message={'role': 'assistant', 'tool_calls': [call]},
                                                  finish_reason='tool_calls')
                if status_code == 200 and is_stream:
                    chunk1 = {
                        "id": "chatcmpl-stub",
                        "object": "chat.completion.chunk",
                        "created": 1700700000,
                        "model": model_name or "stub",
                        "choices": [
                            {
                                "index": 0,
                                "delta": {"role": "assistant", "content": content},
                                "finish_reason": None,
                            }
                        ],
                    }
                    chunk2 = {
                        "id": "chatcmpl-stub",
                        "object": "chat.completion.chunk",
                        "created": 1700700000,
                        "model": model_name or "stub",
                        "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                        "usage": {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20},
                    }
                    if mode == 'inspect' and check and not tool_result:
                        chunk1['choices'][0]['delta'] = {'role': 'assistant', 'tool_calls': [dict(call, index=0)]}
                        chunk2['choices'][0]['finish_reason'] = 'tool_calls'
                    sse = (
                        f"data: {json.dumps(chunk1)}\n\n"
                        f"data: {json.dumps(chunk2)}\n\n"
                        "data: [DONE]\n\n"
                    ).encode("utf-8")
                    try:
                        self.send_response(200)
                        self.send_header("Content-Type", "text/event-stream")
                        self.send_header("Content-Length", str(len(sse)))
                        self.end_headers()
                        self.wfile.write(sse)
                    except OSError:
                        pass
                    return

                encoded = json.dumps(resp_obj).encode("utf-8")
                try:
                    self.send_response(status_code)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(encoded)))
                    self.end_headers()
                    self.wfile.write(encoded)
                except OSError:
                    pass

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.port = self._server.server_address[1]
        self.base_url = f"http://127.0.0.1:{self.port}/v1"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5.0)

    def requests_for_profile(self, profile: str) -> list[dict]:
        with self._lock:
            return [r for r in self.requests if r["profile"] == profile]


class _RealHostGatewayHarness:
    """Drives the isolated host's REAL GatewayPluginInjectionMixin._schedule_plugin_message_injection
    and REAL AIAgent.run_conversation against the loopback OpenAI stub on a background asyncio loop.
    """

    def __init__(
        self,
        *,
        hermes_home: Path,
        served_profiles: list[str],
        stub: _LoopbackOpenAIStub,
        connected_platforms: dict[str, set[str]] | None = None,
    ) -> None:
        from gateway.config import Platform
        from gateway.run_plugin_injection import GatewayPluginInjectionMixin
        from gateway.session import AsyncSessionStore, GatewayConfig, SessionSource, SessionStore
        from hermes_constants import reset_hermes_home_override, set_hermes_home_override

        self._hermes_home = hermes_home
        self._stub = stub
        self.served_profiles = list(served_profiles)
        self.connected_platforms: dict[str, set[str]] = (
            {p: {"slack"} for p in served_profiles}
            if connected_platforms is None
            else {k: set(v) for k, v in connected_platforms.items()}
        )
        self.drop_after_true: bool = False
        self.interrupt_turn: bool = False
        self.authorized: bool = True
        self.observed_pre_llm_user_messages: list[tuple[str, str]] = []
        self.observed_post_llm_responses: list[tuple[str, str]] = []
        self.dispatched_events: list[tuple[str, str, str]] = []
        self.turn_results: list[dict] = []
        self._lock = threading.Lock()
        self._turn_counter = 0
        self._active_agents: list[object] = []
        self._turn_done_events: list[threading.Event] = []
        self._turn_threads: list[threading.Thread] = []

        harness = self

        class _ProfileAdapter:
            def __init__(self, profile: str, platform: Platform) -> None:
                self.profile = profile
                self.platform = platform
                self.is_connected = True

            async def handle_message(self, event) -> None:
                profile_home = harness._profile_home(self.profile)
                with harness._lock:
                    harness._turn_counter += 1
                    turn_num = harness._turn_counter
                    harness.dispatched_events.append(
                        (self.profile, self.platform.value, event.text)
                    )
                meta = event.metadata or {}
                session_id = meta.get('gateway_session_id') or f"sess-{self.profile}-{self.platform.value}-{event.source.chat_id}"
                done_evt = threading.Event()
                loop = asyncio.get_running_loop()
                fut = loop.create_future()

                def _thread_target() -> None:
                    try:
                        res = harness._run_real_agent_turn(
                            profile=self.profile,
                            profile_home=profile_home,
                            platform=self.platform.value,
                            chat_id=event.source.chat_id,
                            session_id=session_id,
                            session_key=meta.get('gateway_session_key'),
                            event_text=event.text,
                            turn_num=turn_num,
                            done_evt=done_evt,
                        )
                        if not loop.is_closed() and not fut.done():
                            loop.call_soon_threadsafe(fut.set_result, res)
                    except BaseException as exc:
                        if not loop.is_closed() and not fut.done():
                            loop.call_soon_threadsafe(fut.set_exception, exc)
                    finally:
                        done_evt.set()

                t = threading.Thread(target=_thread_target, daemon=True)
                with harness._lock:
                    harness._turn_done_events.append(done_evt)
                    harness._turn_threads.append(t)
                t.start()
                await fut

        class _Runner(GatewayPluginInjectionMixin):
            def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
                self._running = True
                self._draining = False
                self._gateway_loop = loop
                self._background_tasks: set[asyncio.Task] = set()
                self._plugin_injection_context = None
                self.config = GatewayConfig(multiplex_profiles=True)
                self.session_store = SessionStore(hermes_home / 'sessions', self.config)
                self.async_session_store = AsyncSessionStore(self.session_store)
                self._adapters: dict[tuple[str, Platform], _ProfileAdapter] = {}

            def _restored_source(self, entry):
                return entry.origin

            def _served_profile_for_home(self, home: Path | None) -> str | None:
                if home is None:
                    return None
                from hermes_constants import hermes_home_key

                key = hermes_home_key(home)
                for prof in harness.served_profiles:
                    if hermes_home_key(harness._profile_home(prof)) == key:
                        return prof
                return None

            def _resolve_profile_home_for_source(self, source: SessionSource) -> Path:
                prof = source.profile or "default"
                return harness._profile_home(prof)

            def _adapters_for_profile(self, profile: str) -> dict[Platform, _ProfileAdapter]:
                out: dict[Platform, _ProfileAdapter] = {}
                for plat_name in harness.connected_platforms.get(profile, ()):
                    try:
                        plat = Platform(plat_name)
                    except ValueError:
                        continue
                    key = (profile, plat)
                    if key not in self._adapters:
                        self._adapters[key] = _ProfileAdapter(profile, plat)
                    out[plat] = self._adapters[key]
                return out

            def _canonicalize(self, source: SessionSource):
                adapter_ref = getattr(source, "_transport_adapter_ref", None)
                adapter = adapter_ref() if callable(adapter_ref) else None
                if adapter is None:
                    return None
                source.profile = adapter.profile
                return types.SimpleNamespace(runtime_profile=adapter.profile)

            def _delivery_adapter_for(self, source: SessionSource):
                if harness.drop_after_true:
                    return None
                prof = source.profile or "default"
                return self._adapters_for_profile(prof).get(source.platform)

            def _session_key_for_source(self, source: SessionSource) -> str:
                prof = source.profile or "default"
                return f"agent:{prof}:{source.platform.value}:{source.chat_id}"

            def _is_user_authorized_for_source(self, source: SessionSource, *, allow_adapter_delegation: bool = False) -> bool:
                del source, allow_adapter_delegation
                return harness.authorized

            async def _authorize_source_prepared(self, source: SessionSource, check_fn):
                del source
                return bool(check_fn())

            def _plugin_origin_admissible(self, source: SessionSource, *, plugin_home: Path | None, plugin_id: str) -> bool:
                del source, plugin_home, plugin_id
                return True

            def _plugin_injection_scope(self, source: SessionSource, home: Path | None = None):
                target_home = home or self._resolve_profile_home_for_source(source)

                class _AsyncHomeCtx:
                    async def __aenter__(self_ctx):
                        self_ctx._tok = set_hermes_home_override(target_home)
                        return target_home

                    async def __aexit__(self_ctx, exc_type, exc, tb):
                        reset_hermes_home_override(self_ctx._tok)

                return _AsyncHomeCtx()

        self._loop = asyncio.new_event_loop()
        self._ready = threading.Event()
        self._runner: _Runner | None = None

        def _loop_main() -> None:
            asyncio.set_event_loop(self._loop)
            self._runner = _Runner(self._loop)
            self._ready.set()
            self._loop.run_forever()

        self._thread = threading.Thread(target=_loop_main, daemon=True)
        self._thread.start()
        self._ready.wait(timeout=10.0)
        assert self._runner is not None

    def _profile_home(self, name: str) -> Path:
        if name == "default":
            return self._hermes_home
        return self._hermes_home / "profiles" / name

    def publish(self) -> None:
        from hermes_cli.plugins import publish_gateway_message_host

        assert self._runner is not None
        publish_gateway_message_host(self._runner, self._runner._schedule_plugin_message_injection)

    def clear(self) -> None:
        from hermes_cli.plugins import clear_published_gateway_message_host

        if self._runner is not None:
            clear_published_gateway_message_host(self._runner)

    def _run_real_agent_turn(
        self,
        *,
        profile: str,
        profile_home: Path,
        platform: str,
        chat_id: str,
        session_id: str,
        session_key: str | None = None,
        event_text: str,
        turn_num: int,
        done_evt: threading.Event | None = None,
    ) -> dict:
        from gateway import session_context
        from hermes_constants import reset_hermes_home_override, set_hermes_home_override
        from run_agent import AIAgent

        tok = set_hermes_home_override(profile_home)
        sess_tokens = session_context.set_session_vars(
            platform=platform,
            chat_id=chat_id,
            session_id=session_id,
            session_key=session_key,
            profile=profile,
        )
        try:
            agent = AIAgent(
                base_url=self._stub.base_url,
                api_key="syn-stub-key",
                provider="custom",
                model=f"stub:{profile}",
                platform=platform,
                chat_id=chat_id,
                session_id=session_id,
                quiet_mode=True,
                skip_context_files=True,
                skip_memory=True,
                skip_background_review=True,
                enabled_toolsets=[],
                max_iterations=3,
            )
            agent._persist_disabled = False
            with self._lock:
                self._active_agents.append(agent)
            prev_on_request = self._stub.on_request
            if self.interrupt_turn:
                # Interrupt while the real HTTP request to the loopback stub is in flight
                # (after pre_llm_call armed the turn) so AIAgent aborts via InterruptedError
                # and finalize_turn skips post_llm_call.
                turn_finished = threading.Event()

                def _interrupt_in_flight(_profile_tag, _joined_user, _body):
                    agent.interrupt()
                    turn_finished.wait(timeout=3.0)

                self._stub.on_request = _interrupt_in_flight
            else:
                turn_finished = None
            try:
                res = agent.run_conversation(
                    user_message=event_text,
                    persist_user_message=event_text,
                    task_id=f"inj-{turn_num}",
                )
                with self._lock:
                    self.turn_results.append(res)
                return res
            finally:
                if turn_finished is not None:
                    turn_finished.set()
                if self.interrupt_turn:
                    self._stub.on_request = prev_on_request
                with self._lock:
                    if agent in self._active_agents:
                        self._active_agents.remove(agent)
                close_fn = getattr(agent, "close", None)
                if callable(close_fn):
                    close_fn()
                sdb = getattr(agent, "_session_db", None)
                if sdb is not None and callable(getattr(sdb, "close", None)):
                    try:
                        sdb.close()
                    except Exception:
                        pass
                client = getattr(agent, "client", None)
                if client is not None and callable(getattr(client, "close", None)):
                    try:
                        client.close()
                    except Exception:
                        pass
        finally:
            if done_evt is not None:
                done_evt.set()
            session_context.clear_session_vars(sess_tokens)
            reset_hermes_home_override(tok)

    def wait_idle(self, timeout: float = 30.0) -> None:
        deadline = time.monotonic() + timeout
        with self._lock:
            threads = list(self._turn_threads)
        for t in threads:
            rem = max(0.0, deadline - time.monotonic())
            t.join(timeout=rem)
            if t.is_alive():
                raise TimeoutError('Agent turn did not finish')

    def close(self) -> None:
        self.clear()
        with self._lock:
            agents = list(self._active_agents)
            threads = list(self._turn_threads)
        for ag in agents:
            try:
                ag.interrupt()
            except Exception:
                pass
        for t in threads:
            t.join(timeout=30.0)
        if self._runner is not None:
            self._runner._running = False
        if not self._loop.is_closed():
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._thread.join(timeout=10.0)
            self._loop.close()
            self._runner.session_store.close_all_db_handles()


class HostLocalReceiptTests(unittest.TestCase):
    """host_delivery.py integration tests in isolated fixtures with real host seams."""

    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        # Warm heavy host/SDK imports once outside individual delivery wait windows
        # (cold import of run_agent/openai under -X tracemalloc=25 can exceed per-test waits).
        import run_agent  # noqa: F401

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(dir=_temp_base_dir(), prefix="rcpttest_")
        self.addCleanup(self._tmp.cleanup)
        self._root = Path(self._tmp.name)
        self._home_dir = self._root / "home"
        self._hermes_home = self._root / "hermes"
        self._home_dir.mkdir(mode=0o700)
        self._hermes_home.mkdir(mode=0o700)

        self._env_patch = patch.dict(
            os.environ,
            {
                "HOME": str(self._home_dir),
                "HERMES_HOME": str(self._hermes_home),
            },
            clear=False,
        )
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
            "HERMES_SESSION_ID",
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

    @contextmanager
    def _enter_profile(self, name: str):
        from hermes_constants import reset_hermes_home_override, set_hermes_home_override

        pdir = self._profile_dir(name)
        token = set_hermes_home_override(pdir)
        try:
            yield pdir
        finally:
            reset_hermes_home_override(token)

    def _write_profile_config(
        self,
        name: str,
        *,
        orchestrator_profile: str | None = None,
        overrides: dict[str, str] | None = None,
        allow_gateway_injection: bool = True,
        policy_boards: list[dict] | None = None,
        self_delivery_origin: dict | None = None,
        dispatch_profiles: list[str] | None = None,
    ) -> Path:
        pdir = self._profile_dir(name)
        pdir.mkdir(parents=True, exist_ok=True, mode=0o700)
        lines = [
            "plugins:",
            "  isolation: in_process",
            "  entries:",
            "    hermes-kanban-manual:",
            f"      allow_gateway_injection: {'true' if allow_gateway_injection else 'false'}",
            "      settings:",
        ]
        if overrides:
            lines.append("        boards:")
            for slug, prof in overrides.items():
                lines.append(f"          {slug}:")
                lines.append(f'            orchestrator_profile: "{prof}"')
        if policy_boards is not None:
            lines.append("        policy:")
            lines.append("          version: 2")
            lines.append("          boards:")
            for b in policy_boards:
                lines.append(f"            - board: {b['board']}")
                tenant = b.get("tenant")
                lines.append(f"              tenant: {'null' if tenant is None else tenant}")
                act = b.get("activity_tools", True)
                lines.append(f"              activity_tools: {'true' if act else 'false'}")
            if self_delivery_origin is not None:
                lines.append("          self_delivery:")
                lines.append("            origin:")
                for k, v in self_delivery_origin.items():
                    lines.append(f"              {k}: {v}")
        lines.append("kanban:")
        lines.append("  dispatch_in_gateway: false")
        lines.append("  reconcile_orphans: false")
        if orchestrator_profile is not None:
            lines.append(f'  orchestrator_profile: "{orchestrator_profile}"')
        if dispatch_profiles is not None:
            lines.append("  dispatch_profiles:")
            for dp in dispatch_profiles:
                lines.append(f"    - {dp}")
        cfg_path = pdir / "config.yaml"
        cfg_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

        from hermes_cli import config as hconfig
        from hermes_cli import config_effective

        hconfig._LOAD_CONFIG_CACHE.clear()
        hconfig._RAW_CONFIG_CACHE.clear()
        hconfig._LAST_EXPANDED_CONFIG_BY_PATH.clear()
        config_effective._EFFECTIVE_CACHE.clear()
        return cfg_path

    def _write_gateway_state(self, served_profiles: list[str]) -> Path:
        state_path = self._hermes_home / "gateway_state.json"
        payload = {
            "kind": "gateway",
            "pid": os.getpid(),
            "gateway_state": "running",
            "served_profiles": list(served_profiles),
        }
        state_path.write_text(json.dumps(payload), encoding="utf-8")
        return state_path

    def _create_board(self, slug: str) -> Path:
        from hermes_cli import kanban_db, kanban_db_boards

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

    def _claim(self, slug, task_id, tenant, run_id=1, assignee='orch', started_at=BASE_TS):
        from gateway import session, session_context
        from hermes_cli.kanban_db_connect import connect_closing

        store = session.SessionStore(self._hermes_home / 'sessions', session.GatewayConfig(multiplex_profiles=True))
        try:
            source = session.SessionSource(session.Platform.SLACK, 'D00000002', user_id='U00000002', profile=assignee)
            entry = store.get_or_create_session(source)
        finally:
            store.close_all_db_handles()
        with self._enter_profile(assignee), connect_closing(board=slug) as conn:
            conn.execute("INSERT INTO tasks(id,title,status,assignee,tenant,created_at) VALUES (?,?,'ready',?,?,?)",
                         (task_id, task_id, assignee, tenant, started_at))
            conn.commit()
            tokens = session_context.set_session_vars(platform='slack', chat_id=source.chat_id, profile=assignee,
                                                      session_key=entry.session_key, session_id=entry.session_id)
            try:
                with patch('time.time', return_value=started_at):
                    result = _load_package().change(conn, 'start', dict(board=slug, task_id=task_id))
                self.assertEqual(result['run_id'], run_id)
                with patch('time.time', return_value=started_at + 600):
                    self.assertTrue(_load_package().db.heartbeat_claim(conn, task_id, claimer='manual:' + assignee))
            finally:
                session_context.clear_session_vars(tokens)
        return entry

    def _make_real_ctx(self, profile: str):
        from hermes_cli import plugins as hplugins
        from hermes_cli.plugins_manifest import PluginManifest

        manifest = PluginManifest(
            name="hermes-kanban-manual",
            version="0.1.0",
            source="user",
            path=str(REPO_ROOT),
        )
        with self._enter_profile(profile):
            mgr = hplugins.get_plugin_manager()
            mgr._discovered = True
            mgr._sweep_finished = True
            ctx = hplugins.PluginContext(manifest, mgr)
        return ctx, mgr

    def _setup_standard_profiles(
        self,
        *,
        board: str = "board-lr",
        tenant: str = "t-lr",
        base_orch: str = "orch",
        overrides: dict[str, str] | None = None,
        served: list[str] | None = None,
        orch_allow_inject: bool = True,
        recipient_allow_inject: bool = True,
    ) -> list[str]:
        served_list = ["default", "orch", "assignee", "recipient", "other"] if served is None else list(served)
        boards_cfg = [
            {"board": board, "tenant": tenant, "activity_tools": True}
        ]
        # Root (default) holds the real orchestrator source; non-default homes carry decoys.
        self._write_profile_config(
            "default",
            orchestrator_profile=base_orch,
            overrides=overrides,
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-DEFAULT"},
        )
        self._write_profile_config(
            "orch",
            orchestrator_profile="other",  # decoy ignored
            overrides={board: "other"},  # decoy ignored
            allow_gateway_injection=orch_allow_inject,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-ORCH"},
        )
        self._write_profile_config(
            "assignee",
            orchestrator_profile="assignee",  # decoy ignored
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-ASSIGNEE"},
        )
        self._write_profile_config(
            "recipient",
            orchestrator_profile="recipient",  # decoy ignored
            allow_gateway_injection=recipient_allow_inject,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-RECIPIENT"},
        )
        self._write_profile_config(
            "other",
            orchestrator_profile="other",  # decoy ignored
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-OTHER"},
        )
        self._write_gateway_state(served_list)
        return served_list

    def _build_instance(
        self,
        profile: str,
        *,
        clock,
        wait_timeout_seconds: float = 90.0,
        stop_predicate=None,
    ):
        hp = _import_mod("host_policy")
        hd_mod = _import_mod("host_delivery")
        drv_mod = _import_mod("host_driver")

        ctx, mgr = self._make_real_ctx(profile)
        with self._enter_profile(profile):
            scope = hp.PluginScope.capture_at_register(ctx)
            pol_res = hp.load_policy(scope, at_register=True, check_session=False)
        self.assertTrue(pol_res.ok, pol_res)
        assert pol_res.policy is not None

        eng_box: list = []

        def _is_stopped() -> bool:
            if stop_predicate is not None and stop_predicate():
                return True
            return bool(eng_box and eng_box[0].stopped)

        delivery = hd_mod.HostDelivery(
            scope=scope,
            self_delivery=pol_res.policy.self_delivery,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=clock,
            stop_predicate=_is_stopped,
            wait_timeout_seconds=wait_timeout_seconds,
            held_service_accessor=lambda slug: (
                eng_box[0]._held_boards[slug].board_service
                if eng_box and slug in eng_box[0]._held_boards
                else None
            ),
            held_activity_accessor=lambda slug: (
                eng_box[0]._held_boards[slug].board_store.activity_store
                if eng_box and slug in eng_box[0]._held_boards
                else None
            ),
        )
        ctx.register_hook("pre_llm_call", delivery.on_pre_llm_call)
        ctx.register_hook("post_llm_call", delivery.on_post_llm_call)

        engine = drv_mod.HostDriverEngine(
            scope=scope,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=clock,
            route_resolver=delivery.resolve_route,
            delivery_sink=delivery.deliver,
        )
        eng_box.append(engine)
        self.addCleanup(engine.shutdown)
        return ctx, mgr, scope, delivery, engine

    # ── Stale-card verified check detector ─────────────────────────────────

    def test_stale_card_one_verified_check_to_claimant_via_inject(self) -> None:
        """Only the claiming session gets the verified context; the observer holds the same board."""
        from hermes_cli import kanban_db

        ho = _import_mod("handoff")
        el = _import_mod("episode_ledger")
        hd_mod = _import_mod("host_delivery")

        served = self._setup_standard_profiles(board="board-lr", tenant="t-lr", base_orch="orch")
        bdir = self._create_board("board-lr")
        self._claim('board-lr', 't_10000001', 't-lr', assignee='assignee')
        board_db_path = kanban_db.kanban_db_path("board-lr")
        digest_before = _file_sha256(board_db_path)

        stub = _LoopbackOpenAIStub()
        self.addCleanup(stub.close)
        gw = _RealHostGatewayHarness(
            hermes_home=self._hermes_home,
            served_profiles=served,
            stub=stub,
        )
        self.addCleanup(gw.close)
        gw.publish()

        clock = ho.SyntheticClock(BASE_TS + 600)
        _, _, _, _, eng_orch = self._build_instance("orch", clock=clock.now)
        ctx_owner, _, _, delivery, eng_assignee = self._build_instance("assignee", clock=clock.now)
        _, _, _, _, eng_recip = self._build_instance("recipient", clock=clock.now)
        _, _, _, _, eng_other = self._build_instance("other", clock=clock.now)

        # Observe the claimant's actual pre_llm_call input.
        observed_pre_user_msgs: list[str] = []
        ctx_owner.register_hook(
            "pre_llm_call",
            lambda **kw: (observed_pre_user_msgs.append(kw.get("user_message")), None)[1],
        )

        # 1. At 600 s (< 900 s threshold): ZERO checks in any profile.
        with self._enter_profile("orch"):
            r600 = eng_orch.run_boards()
        self.assertTrue(r600["boards"]["board-lr"]["ok"], r600)
        with self._enter_profile('assignee'):
            self.assertTrue(eng_assignee.run_boards()['boards']['board-lr']['ok'])
        self.assertEqual(stub.requests, [])

        # At 1200 s only the claimant can deliver, despite the observer's hold.
        clock.advance(600)
        from concurrent.futures import ThreadPoolExecutor
        ready = threading.Barrier(2, timeout=10)

        def scan(profile, engine):
            with self._enter_profile(profile):
                ready.wait()
                return engine.run_boards()

        with self.assertLogs(hd_mod.__name__, level="INFO") as delivery_logs:
            with ThreadPoolExecutor(max_workers=2) as pool:
                observer = pool.submit(scan, 'orch', eng_orch)
                claimant = pool.submit(scan, 'assignee', eng_assignee)
                self.assertTrue(observer.result()['boards']['board-lr']['held'])
                r1200 = claimant.result()
            with self._enter_profile("recipient"):
                eng_recip.run_boards()
            with self._enter_profile("other"):
                eng_other.run_boards()

        b_res = r1200["boards"]["board-lr"]
        self.assertTrue(b_res["ok"], b_res)
        cards = b_res["owner_scan"]["cards"]
        self.assertEqual(len(cards), 1)
        card_rep = cards[0]
        self.assertEqual(card_rep["delivery_status"], "accepted")
        self.assertTrue(card_rep["live_receipt"])
        self.assertEqual(card_rep["committed_ledger_state"], "accepted")
        self.assertEqual(card_rep["recipient_id"], "assignee")  # watchdog keeps card assignee

        # Independent model-input proof from the loopback HTTP server:
        gw.wait_idle()
        self.assertEqual(len(stub.requests_for_profile("assignee")), 1)
        self.assertEqual(stub.requests_for_profile("orch"), [])
        self.assertEqual(stub.requests_for_profile("recipient"), [])
        self.assertEqual(stub.requests_for_profile("other"), [])
        self.assertEqual(stub.requests_for_profile("default"), [])

        model_input = stub.requests_for_profile("assignee")[0]["user_text"]
        self.assertIn("KMW-CHECK/2 kind=stale ", model_input)
        self.assertNotIn("orch=orch", model_input)
        self.assertNotIn("KMW-RECEIPT/2 ", model_input)
        self.assertIn("t_10000001", model_input)

        # Exact-line user_message at pre_llm_call matches one-line payload.
        self.assertEqual(len(observed_pre_user_msgs), 1)
        parsed = hd_mod.parse_check_payload(observed_pre_user_msgs[0])
        self.assertIsNotNone(parsed, f"Observed pre_llm_call user_message did not exact-match: {observed_pre_user_msgs[0]!r}")
        assert parsed is not None
        self.assertEqual(parsed.kind, "stale")
        self.assertIsNone(parsed.orch)
        self.assertIsNone(parsed.src)

        # Delivery target record logged & buffered with NO nonce, loc, or receipt leaked!
        records = delivery.drain_board_deliveries("board-lr")
        self.assertEqual(len(records), 1)
        rec = records[0]
        self.assertEqual(rec["kind"], "stale_card")
        self.assertEqual(rec["board"], "board-lr")
        self.assertEqual(rec["task"], "t_10000001")
        self.assertEqual(rec["run"], 1)
        self.assertEqual(rec["target"], "assignee")
        self.assertNotIn('source', rec)
        self.assertEqual(rec["status"], "accepted")
        self.assertIn("episode_key", rec)
        for forbidden_key in ("nonce", "send_nonce", "loc", "receipt", "receipt_id"):
            self.assertNotIn(forbidden_key, rec)
        joined_logs = "\n".join(delivery_logs.output)
        self.assertNotIn(parsed.nonce, joined_logs)
        self.assertNotIn(parsed.loc, joined_logs)
        self.assertNotIn(card_rep["receipt_id"], joined_logs)

        # Neither the observer nor the claimant mutates the Kanban database.
        eng_orch.shutdown()
        ledger_conn = sqlite3.connect(str(bdir / "hermes-kanban-manual" / "ledger.db"))
        self.addCleanup(ledger_conn.close)
        diag = el.read_diagnostics(ledger_conn, shard_id="kmw:board-lr:assignee")
        self.assertFalse(diag.disabled)
        self.assertEqual(_file_sha256(board_db_path), digest_before)
        self.assertEqual(len(gw.dispatched_events), 1)
        self.assertEqual(gw.dispatched_events[0][0], "assignee")

    def test_override_does_not_route_stale_to_fixed_origin(self) -> None:
        ho = _import_mod("handoff")
        hd_mod = _import_mod("host_delivery")

        served = self._setup_standard_profiles(
            board="board-ov",
            tenant="t-ov",
            base_orch="default",
            overrides={"board-ov": "orch"},
        )
        self._create_board("board-ov")
        self._claim('board-ov', 't_0000aa01', 't-ov')

        stub = _LoopbackOpenAIStub()
        self.addCleanup(stub.close)
        gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
        self.addCleanup(gw.close)
        gw.publish()

        clock = ho.SyntheticClock(BASE_TS + 1200)
        _, _, _, deliv_orch, eng_orch = self._build_instance("orch", clock=clock.now)

        with self._enter_profile("orch"):
            res = eng_orch.run_boards()

        card_rep = res["boards"]["board-ov"]["scan"]["cards"][0]
        self.assertEqual(card_rep["delivery_status"], "accepted")
        self.assertTrue(card_rep["live_receipt"])
        self.assertEqual(len(gw.dispatched_events), 1)
        injected_line = gw.dispatched_events[0][2]
        parsed = hd_mod.parse_check_payload(injected_line)
        self.assertIsNotNone(parsed)
        assert parsed is not None
        self.assertIsNone(parsed.orch)
        self.assertIsNone(parsed.src)
        recs = deliv_orch.drain_board_deliveries("board-ov")
        self.assertNotIn('source', recs[0])
        self.assertEqual(recs[0]["target"], "orch")

    # ── Every delivery pre-check + served_profiles=[] -> zero inject calls ─

    def test_prechecks_all_refuse_proven_non_send_zero_inject_calls(self) -> None:
        """All delivery pre-checks in order + served_profiles=[] -> route_unavailable, proven_non_send=True, 0 inject calls."""
        hd_mod = _import_mod("host_delivery")
        hp = _import_mod("host_policy")
        wd = _import_mod("watchdog")

        self._setup_standard_profiles(board="board-pre", tenant="t-pre", base_orch="orch")
        self._create_board("board-pre")

        inject_calls: list[tuple] = []
        ctx_orch, _ = self._make_real_ctx("orch")
        with self._enter_profile("orch"):
            scope_orch = hp.PluginScope.capture_at_register(ctx_orch)

        def _make_req(kind: str = "stale_card", recipient_id: str = "assignee"):
            route = wd.VerifiedAssigneeRoute(
                assignee_id=recipient_id,
                route_id="self",
                channel="inject",
                authority_verified=True,
            )
            if kind == "stale_card":
                return wd.DeliveryRequest(
                    kind="stale_card",
                    board_identity="board-pre",
                    tenant="t-pre",
                    task_id="t_11111111",
                    run_id=1,
                    recipient_id=recipient_id,
                    route=route,
                    prompt="NEVER SENT",
                    episode_key="board-pre:t-pre:t_11111111:1:0:1700700000",
                    send_nonce="0123456789abcdef0123456789abcdef",
                )
            return wd.DeliveryRequest(
                kind="h1_reminder",
                board_identity="board-pre",
                tenant="t-pre",
                task_id="t_11111111",
                run_id=1,
                recipient_id=recipient_id,
                route=route,
                prompt="NEVER SENT",
                send_nonce="0123456789abcdef0123456789abcdef",
                handoff_id="h1_1111",
                attempt_id=1,
                attempt_number=1,
                attempt_kind="reminder",
            )

        from hermes_cli import plugins as hplugins

        marker = object()
        hplugins.publish_gateway_message_host(marker, lambda **kw: (inject_calls.append(kw), True)[1])
        self.addCleanup(hplugins.clear_published_gateway_message_host, marker)

        valid_sd = hp.SelfDeliveryConfig(
            origin={"platform": "slack", "chat_id": "C-SYN-ORCH"},
            platform="slack",
            chat_id="C-SYN-ORCH",
            profile=None,
        )

        # 1. instance_stopped wins even before scope_ok.
        d_stopped = hd_mod.HostDelivery(
            scope=scope_orch,
            self_delivery=valid_sd,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            stop_predicate=lambda: True,
        )
        with self._enter_profile("other"):  # ambient mismatch too, but instance_stopped must come FIRST!
            out = d_stopped.deliver(_make_req())
        self.assertEqual(out.status, "route_unavailable")
        self.assertTrue(out.proven_non_send)
        self.assertEqual(out.reason, "instance_stopped")

        # 2. scope_ok (2): ambient mismatch.
        d_ok = hd_mod.HostDelivery(
            scope=scope_orch,
            self_delivery=valid_sd,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
        )
        with self._enter_profile("other"):
            out = d_ok.deliver(_make_req())
        self.assertEqual((out.status, out.proven_non_send, out.reason), ("route_unavailable", True, "scope_ambient_mismatch"))

        # 3. served_profiles: [] -> scope_owner_not_served, 0 inject calls.
        self._write_gateway_state([])
        with self._enter_profile("orch"):
            out = d_ok.deliver(_make_req())
        self.assertEqual((out.status, out.proven_non_send, out.reason), ("route_unavailable", True, "scope_owner_not_served"))
        self._write_gateway_state(["default", "orch", "assignee", "recipient", "other"])

        # 4. scope_ok (4): HERMES_PLUGIN_HOST_PROCESS=1 -> scope_isolation_host.
        with self._enter_profile("orch"), patch.dict(os.environ, {"HERMES_PLUGIN_HOST_PROCESS": "1"}):
            out = d_ok.deliver(_make_req())
        self.assertEqual((out.status, out.proven_non_send, out.reason), ("route_unavailable", True, "scope_isolation_host"))

        # 5. self_delivery_unconfigured.
        d_unconf = hd_mod.HostDelivery(
            scope=scope_orch,
            self_delivery=None,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
        )
        with self._enter_profile("orch"):
            out = d_unconf.deliver(_make_req('h1_reminder', 'orch'))
        self.assertEqual((out.status, out.proven_non_send, out.reason), ("route_unavailable", True, "self_delivery_unconfigured"))

        # 6. self_delivery_origin_invalid.
        d_inv = hd_mod.HostDelivery(
            scope=scope_orch,
            self_delivery={"origin": {"platform": "slack", "chat_id": "   "}},
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
        )
        with self._enter_profile("orch"):
            out = d_inv.deliver(_make_req('h1_reminder', 'orch'))
        self.assertEqual((out.status, out.proven_non_send, out.reason), ("route_unavailable", True, "self_delivery_origin_invalid"))

        # 7. self_delivery_origin_foreign.
        d_for = hd_mod.HostDelivery(
            scope=scope_orch,
            self_delivery={"origin": {"platform": "slack", "chat_id": "C1", "profile": "other"}},
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
        )
        with self._enter_profile("orch"):
            out = d_for.deliver(_make_req('h1_reminder', 'orch'))
        self.assertEqual((out.status, out.proven_non_send, out.reason), ("route_unavailable", True, "self_delivery_origin_foreign"))

        # 8. gateway_injection_not_consented (allow_gateway_injection: false in owner's config.yaml).
        self._write_profile_config(
            "orch",
            allow_gateway_injection=False,
            policy_boards=[{"board": "board-pre", "tenant": "t-pre", "activity_tools": True}],
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-ORCH"},
        )
        with self._enter_profile("orch"):
            out = d_ok.deliver(_make_req())
        self.assertEqual((out.status, out.proven_non_send, out.reason), ("route_unavailable", True, "gateway_injection_not_consented"))
        self._write_profile_config(
            "orch",
            allow_gateway_injection=True,
            policy_boards=[{"board": "board-pre", "tenant": "t-pre", "activity_tools": True}],
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-ORCH"},
        )

        # 9. gateway_injection_unavailable (process_role != "gateway").
        with self._enter_profile("orch"), patch.object(ctx_orch, "process_role", return_value="cli"):
            out = d_ok.deliver(_make_req())
        self.assertEqual((out.status, out.proven_non_send, out.reason), ("route_unavailable", True, "gateway_injection_unavailable"))

        # 10. H1 target_not_owner (defensive).
        with self._enter_profile("orch"):
            out = d_ok.deliver(_make_req(kind="h1_reminder", recipient_id="recipient"))
        self.assertEqual((out.status, out.proven_non_send, out.reason), ("route_unavailable", True, "target_not_owner"))

        # ZERO inject calls across every single pre-check refusal!
        self.assertEqual(inject_calls, [])

    def test_monitor_then_configured_false(self):
        self._check_uncertain_calls(monitor=True)

    def test_scheduler_exception_converted_to_false(self):
        self._check_uncertain_calls(monitor=False)

    def _check_uncertain_calls(self, *, monitor):
        from gateway import session_context
        from hermes_cli import plugins

        hd, ho, hs = map(_import_mod, ("host_driver", "handoff", "host_store"))
        board, tenant, task = "board-diag", "t-diag", "t_1234abcd"
        self._setup_standard_profiles(board=board, tenant=tenant)
        path = self._create_board(board) / "hermes-kanban-manual"
        clock = ho.SyntheticClock(BASE_TS)
        scope = ho.Scope(board, tenant, task, 1)
        recipient = ho.PrincipalContext("recipient", scope)
        calls = []
        armed = []

        def schedule(**request):
            calls.append(request["content"])
            if "kind=stale " in request["content"]:
                tokens = session_context.set_session_vars(
                    platform='slack', chat_id='D00000002', session_id=entry.session_id, profile='assignee',
                    session_key=entry.session_key,
                )
                try:
                    pre = delivery.on_pre_llm_call(session_id=entry.session_id, turn_id="turn-diag",
                                                   platform="slack", user_message=request["content"])
                    armed.append(pre['context'])
                finally:
                    session_context.clear_session_vars(tokens)
            if not monitor:
                raise RuntimeError("scheduler fault")
            return False

        plugins.publish_gateway_message_host(self, schedule)
        self.addCleanup(plugins.clear_published_gateway_message_host, self)

        def activity():
            return hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False)

        with activity() as bs:
            store = bs.activity_store
            for i, tid in enumerate((task, "t_1234abce", "t_1234abcf"), 1):
                entry = self._claim(board, tid, tenant, i, 'assignee')
                store.sync_task_state(board, tenant, tid, i, "assignee", "running", "manual:assignee", None)
            store.set_task_hold(board_id=board, tenant_id=tenant, task_id="t_1234abce", hold_reason="approval")
            svc = ho.OfflineHandoffService(store, clock)
            first, pending = [svc._create_handoff_immediate_route_unavailable(
                ho.PrincipalContext("assignee", scope),
                ho.HandoffPayload(key, "recipient", "decision", "ack", "one", "two", "check"),
            ) for key in ("first", "second")]
            svc.ack_handoff(recipient, handoff_id=first.handoff_id, origin_comment_id=first.comment_id)
            initial = store.list_attempts(pending.handoff_id)
            self.assertEqual([a.status for a in initial], ["failed"])
            clock.advance(600)
            progress = ho.PrincipalContext("assignee", ho.Scope(board, tenant, "t_1234abcf", 3))
            svc.record_progress(progress, evidence="step")

        if monitor:
            status = path / "scan-status.json"
            for profile in ("orch", "recipient"):
                self._write_profile_config(profile, policy_boards=[{"board": board, "tenant": tenant}])
                ctx, mgr = self._make_real_ctx(profile)
                with self._enter_profile(profile):
                    reg = hd.wire_host_driver(ctx)
                    self.assertTrue(reg.registered, reg.reason)
                    self.addCleanup(reg.unload)
                    self.assertIsNotNone(reg.delivery)
                    self.assertEqual(len(mgr.get_platform_handler_factories('slack')), 1)
                    if profile == "orch":
                        for delta, stale in ((0, 0), (299, 0), (1, 1), (300, 1)):
                            clock.advance(delta)
                            engine = hd.HostDriverEngine(scope=reg.driver._scope, clock=clock.now,
                                                         registered_policy=reg.driver._engine._registered_policy)
                            with self.assertLogs(hd.__name__, level="INFO") as logs:
                                result = engine.run_boards()
                            self.assertTrue(result["boards"][board]["ok"], result)
                            self.assertIn(f"stale={stale}", "\n".join(logs.output))
                            doc = json.loads(status.read_text())
                            self.assertEqual((doc["scan_code"], doc["scanned_at"], doc["deliveries"]),
                                             ("self_delivery_unconfigured", clock.now(), []))
                            engine.shutdown()
                    else:
                        before = status.read_bytes()
                        self.assertEqual(reg.driver._engine.run_boards()["boards"][board]["code"], "not_orchestrator")
                        self.assertEqual(status.read_bytes(), before)
                    reg.unload()
            self.assertFalse((path / "ledger.db").exists())
            with activity() as bs:
                self.assertEqual(bs.activity_store.list_attempts(pending.handoff_id), initial)
            self.assertEqual(calls, [])
            self._setup_standard_profiles(board=board, tenant=tenant)
        else:
            clock.advance(600)

        for delta in (0, 1200):
            clock.advance(delta)
            with activity() as bs:
                svc = ho.OfflineHandoffService(bs.activity_store, clock)
                for tid, run in (("t_1234abce", 2), ("t_1234abcf", 3)):
                    actor = ho.PrincipalContext("assignee", ho.Scope(board, tenant, tid, run))
                    self.assertTrue(svc.record_progress(actor, evidence=f"step-{clock.now()}").advanced)
            for profile in ('orch', 'assignee', 'recipient'):
                _, _, _, delivery, engine = self._build_instance(profile, clock=clock.now)
                with self._enter_profile(profile):
                    result = engine.run_boards()["boards"][board]
                    if profile == 'assignee' and not delta:
                        self.assertEqual(len(armed), 1)
                        self.assertIn(task, armed[0])
                        delivery.on_post_llm_call(session_id=entry.session_id, turn_id='turn-diag',
                                                  assistant_response='ordinary')
                        self.assertEqual(delivery.drain_board_deliveries(board)[0]["status"], "unknown")
                engine.shutdown()
                self.assertTrue(result["ok"], result)
                self.assertFalse(delivery._pending)
                self.assertFalse(delivery._armed_turns)
            self.assertEqual(len(calls), 2, calls)
            self.assertIn("kind=stale ", calls[0])
            self.assertIn("kind=h1 ", calls[1])
            with activity() as bs:
                svc = ho.OfflineHandoffService(bs.activity_store, clock)
                self.assertTrue(svc.get_handoff(recipient, first.handoff_id).acked)
                self.assertFalse(svc.get_handoff(recipient, pending.handoff_id).acked)
                self.assertEqual([a.status for a in bs.activity_store.list_attempts(pending.handoff_id)],
                                 ["failed", "unknown"])

    def test_inject_false_is_unknown_after_call(self) -> None:
        """Direct engine bypasses the disconnected tick gate; False cannot prove non-send."""
        ho = _import_mod("handoff")
        el = _import_mod("episode_ledger")

        served = self._setup_standard_profiles(board="board-f", tenant="t-f", base_orch="orch")
        bdir = self._create_board("board-f")
        self._claim('board-f', 't_22222222', 't-f')

        stub = _LoopbackOpenAIStub()
        self.addCleanup(stub.close)
        # A keyed submission can be dropped asynchronously without an adapter.
        gw = _RealHostGatewayHarness(
            hermes_home=self._hermes_home,
            served_profiles=served,
            stub=stub,
            connected_platforms={"orch": set()},
        )
        self.addCleanup(gw.close)
        gw.publish()

        clock = ho.SyntheticClock(BASE_TS + 1200)
        _, _, _, _, eng_orch = self._build_instance('orch', clock=clock.now, wait_timeout_seconds=1)

        with self._enter_profile("orch"):
            r1 = eng_orch.run_boards()
        c1 = r1["boards"]["board-f"]["scan"]["cards"][0]
        self.assertEqual(c1["delivery_status"], "unknown")
        self.assertEqual(c1["committed_ledger_state"], "unknown")
        self.assertEqual(stub.requests, [])

        # Ledger stays enabled!
        conn = sqlite3.connect(str(bdir / "hermes-kanban-manual" / "ledger.db"))
        self.addCleanup(conn.close)
        self.assertFalse(el.read_diagnostics(conn, shard_id="kmw:board-f").disabled)

        # Reconnection does not authorize replay of an uncertain call.
        gw.connected_platforms["orch"] = {"slack"}
        clock.advance(600)
        with self._enter_profile("orch"):
            r2 = eng_orch.run_boards()
        c2 = r2["boards"]["board-f"]["scan"]["cards"][0]
        self.assertEqual(c2["delivery_status"], "not_attempted")
        self.assertFalse(c2["live_receipt"])
        self.assertEqual(stub.requests, [])

    # ── Boot window: no published injector -> transient_non_send, ledger enabled ──

    def test_boot_window_inject_unavailable_is_transient_and_ledger_stays_enabled(self) -> None:
        """Before injector publication defer without calling; after publication deliver once."""
        ho = _import_mod("handoff")
        el = _import_mod("episode_ledger")

        served = self._setup_standard_profiles(board="board-boot", tenant="t-boot", base_orch="orch")
        bdir = self._create_board("board-boot")
        self._claim('board-boot', 't_33333333', 't-boot')

        stub = _LoopbackOpenAIStub()
        self.addCleanup(stub.close)
        gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
        self.addCleanup(gw.close)
        # Deliberately DO NOT call gw.publish() yet; set _HERMES_GATEWAY=1 so process_role()=="gateway".

        clock = ho.SyntheticClock(BASE_TS + 1200)
        _, _, _, _, eng_orch = self._build_instance("orch", clock=clock.now)

        with patch.dict(os.environ, {"_HERMES_GATEWAY": "1"}, clear=False):
            with self._enter_profile("orch"):
                r1 = eng_orch.run_boards()

        c1 = r1["boards"]["board-boot"]["scan"]["cards"][0]
        self.assertEqual(c1["delivery_status"], "transient_non_send")
        self.assertEqual(c1["committed_ledger_state"], "retry_wait")
        self.assertEqual(stub.requests, [])

        conn = sqlite3.connect(str(bdir / "hermes-kanban-manual" / "ledger.db"))
        self.addCleanup(conn.close)
        self.assertFalse(el.read_diagnostics(conn, shard_id="kmw:board-boot").disabled)

        # Publish injector -> next eligible tick delivers.
        gw.publish()
        clock.advance(600)
        with self._enter_profile("orch"):
            r2 = eng_orch.run_boards()
        c2 = r2["boards"]["board-boot"]["scan"]["cards"][0]
        self.assertEqual(c2["delivery_status"], "accepted")
        self.assertTrue(c2["live_receipt"])
        gw.wait_idle()
        self.assertEqual(len(stub.requests_for_profile("orch")), 1)

    # ── Exception escaping inject_message -> unknown, no replay ─────────────

    def test_inject_exception_is_unknown_no_replay(self) -> None:
        """Exception escaping ctx.inject_message -> unknown, proven_non_send=False, no replay, ledger enabled."""
        ho = _import_mod("handoff")
        el = _import_mod("episode_ledger")

        served = self._setup_standard_profiles(board="board-exc", tenant="t-exc", base_orch="orch")
        bdir = self._create_board("board-exc")
        self._claim('board-exc', 't_34343434', 't-exc')

        stub = _LoopbackOpenAIStub()
        self.addCleanup(stub.close)
        gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
        self.addCleanup(gw.close)
        gw.publish()

        clock = ho.SyntheticClock(BASE_TS + 1200)
        ctx_orch, _, _, _, eng_orch = self._build_instance("orch", clock=clock.now)

        with patch.object(ctx_orch, "inject_message", side_effect=RuntimeError("inject boom")):
            with self._enter_profile("orch"):
                r1 = eng_orch.run_boards()
        c1 = r1["boards"]["board-exc"]["scan"]["cards"][0]
        self.assertEqual(c1["delivery_status"], "unknown")
        self.assertEqual(c1["committed_ledger_state"], "unknown")
        self.assertFalse(c1["live_receipt"])

        # Subsequent tick MUST NOT replay an unknown episode; ledger remains enabled.
        clock.advance(600)
        with self._enter_profile("orch"):
            r2 = eng_orch.run_boards()
        self.assertEqual(r2["boards"]["board-exc"]["scan"]["cards"][0]["delivery_status"], "not_attempted")
        self.assertEqual(stub.requests, [])

        conn = sqlite3.connect(str(bdir / "hermes-kanban-manual" / "ledger.db"))
        self.addCleanup(conn.close)
        self.assertFalse(el.read_diagnostics(conn, shard_id="kmw:board-exc").disabled)

    def test_stale_receipt_precedes_provider_but_requires_dispatch(self) -> None:
        ho = _import_mod("handoff")
        el = _import_mod("episode_ledger")

        variants = [
            ("provider_failure", "http_400", False, False),
            ("interrupted_turn", "echo_receipt", True, False),
            ("missing_line", "missing_receipt", False, False),
            ("duplicated_line", "duplicate_receipt", False, False),
            ("altered_line", "altered_receipt", False, False),
            ("dropped_after_true", "echo_receipt", False, True),
        ]

        for idx, (label, stub_mode, interrupt_turn, drop_after_true) in enumerate(variants, start=1):
            with self.subTest(variant=label):
                _clear_host_caches()
                slug = f"board-v{idx}"
                tenant = f"t-v{idx}"
                tid = f"t_4444000{idx}"
                served = self._setup_standard_profiles(board=slug, tenant=tenant, base_orch="orch")
                bdir = self._create_board(slug)
                self._claim(slug, tid, tenant)

                stub = _LoopbackOpenAIStub()
                stub.mode = stub_mode
                gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
                gw.interrupt_turn = interrupt_turn
                gw.drop_after_true = drop_after_true
                gw.publish()
                try:
                    clock = ho.SyntheticClock(BASE_TS + 1200)
                    wait_s = 3.0 if (drop_after_true or interrupt_turn or stub_mode == "http_400") else 90.0
                    _, _, _, deliv_orch, eng_orch = self._build_instance(
                        "orch", clock=clock.now, wait_timeout_seconds=wait_s
                    )
                    with self._enter_profile("orch"):
                        r1 = eng_orch.run_boards()
                    c1 = r1["boards"][slug]["scan"]["cards"][0]
                    expected = 'unknown' if drop_after_true else 'accepted'
                    self.assertEqual(c1['delivery_status'], expected, label)
                    self.assertEqual(c1['committed_ledger_state'], expected, label)
                    self.assertEqual(c1['live_receipt'], not drop_after_true, label)
                    # Wait for the first turn's background thread to settle before snapshotting
                    # stub.requests so first-turn teardown never races the no-replay check.
                    gw.wait_idle(timeout=30.0)
                    self.assertEqual(bool(stub.requests), not drop_after_true, label)
                    if interrupt_turn:
                        self.assertTrue(
                            gw.turn_results and gw.turn_results[-1].get("interrupted") is True,
                            f"Expected real AIAgent turn to exit interrupted: {gw.turn_results}",
                        )

                    # No replay on next tick!
                    reqs_before = len(stub.requests)
                    clock.advance(600)
                    with self._enter_profile("orch"):
                        r2 = eng_orch.run_boards()
                    self.assertEqual(r2["boards"][slug]["scan"]["cards"][0]["delivery_status"], "not_attempted")
                    self.assertEqual(len(stub.requests), reqs_before)

                    # Ledger never disabled.
                    eng_orch.shutdown()
                    conn = sqlite3.connect(str(bdir / "hermes-kanban-manual" / "ledger.db"))
                    try:
                        self.assertFalse(el.read_diagnostics(conn, shard_id=f"kmw:{slug}").disabled)
                    finally:
                        conn.close()
                finally:
                    gw.close()
                    stub.close()

    # ── Orchestrator changed at revalidation -> proven non-send ─────────────

    def test_observer_change_cannot_authorize_foreign_delivery(self) -> None:
        ho = _import_mod("handoff")
        hp = _import_mod("host_policy")
        hs = _import_mod("host_store")
        hb = _import_mod("host_board")
        hd_mod = _import_mod("host_delivery")
        wd = _import_mod("watchdog")

        served = self._setup_standard_profiles(board="board-reval", tenant="t-reval", base_orch="orch")
        self._create_board("board-reval")
        self._claim('board-reval', 't_55555555', 't-reval', assignee='assignee')
        self._claim('board-reval', 't_55555556', 't-reval', 2, started_at=BASE_TS + 1000)

        stub = _LoopbackOpenAIStub()
        self.addCleanup(stub.close)
        gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
        self.addCleanup(gw.close)
        gw.publish()

        clock = ho.SyntheticClock(BASE_TS + 1200)
        ctx_orch, _ = self._make_real_ctx("orch")
        with self._enter_profile("orch"):
            scope_orch = hp.PluginScope.capture_at_register(ctx_orch)
            pol_res = hp.load_policy(scope_orch, at_register=True, check_session=False)
        assert pol_res.policy is not None

        deliv_orch = hd_mod.HostDelivery(
            scope=scope_orch,
            self_delivery=pol_res.policy.self_delivery,
            orchestrator_resolver=hp.build_root_orchestrator_resolver(),
            clock=clock.now,
        )

        # Flip root config.yaml during snapshot revalidation (after reserve, before deliver).
        base_reval = hb.make_snapshot_revalidator(expected_slug="board-reval")
        flipped = {"done": False}

        def _flipping_revalidator(b, t, tid):
            snap = base_reval(b, t, tid)
            if not flipped["done"]:
                flipped["done"] = True
                # Change root base orchestrator to another profile (other).
                self._write_profile_config(
                    "default",
                    orchestrator_profile="other",
                    policy_boards=[{"board": "board-reval", "tenant": "t-reval", "activity_tools": True}],
                    self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-DEFAULT"},
                )
            return snap

        with hs.open_board_store("board-reval", open_ledger=True, open_activity=True, open_receiver=False) as bs:
            assert bs.ledger is not None
            scan_rt = wd.OfflineScanRuntime(
                ledger=bs.ledger,
                shard_id="kmw:board-reval",
                scanner_id="orch:test-reval",
                approved_scopes=pol_res.policy.approved_scopes(),
                clock=clock.now,
                snapshot_provider=hb.make_snapshot_provider("board-reval"),
                snapshot_revalidator=_flipping_revalidator,
                route_resolver=deliv_orch.resolve_route,
                delivery_sink=deliv_orch.deliver,
                dispatcher_guard=hb.check_dispatcher_guard,
            )
            coord = wd.H1Coordinator(scan_runtime=scan_rt)
            with self._enter_profile("orch"):
                scan_res = coord.scan_once(respect_cadence=False)

            card_rep = scan_res["cards"][0]
            self.assertEqual(card_rep["delivery_status"], "unavailable")
            self.assertEqual(card_rep["committed_ledger_state"], "retry_wait")
            self.assertEqual(stub.requests, [])
            self.assertEqual(gw.dispatched_events, [])

            recs = deliv_orch.drain_board_deliveries("board-reval")
            self.assertEqual(len(recs), 1)
            self.assertEqual(recs[0]["status"], "route_unavailable")
            self.assertTrue(flipped['done'])
            self.assertEqual(recs[0]['reason'], 'target_not_owner')

            # A missing mapping must also refuse an otherwise valid local claim.
            self._write_profile_config(
                "default",
                orchestrator_profile="",
                policy_boards=[{"board": "board-reval", "tenant": "t-reval", "activity_tools": True}],
                self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-DEFAULT"},
            )
            route = deliv_orch.resolve_route('orch', 'board-reval', 't-reval', 't_55555556', 2)
            req = wd.DeliveryRequest(
                kind="stale_card",
                board_identity="board-reval",
                tenant="t-reval",
                task_id='t_55555556',
                run_id=2,
                recipient_id='orch',
                route=route,
                prompt="NEVER",
                episode_key=f'board-reval:t-reval:t_55555556:2:0:{BASE_TS + 1000}',
                send_nonce="abcdef0123456789abcdef0123456789",
            )
            with self._enter_profile("orch"):
                out_ref = deliv_orch.deliver(req)
            self.assertEqual((out_ref.status, out_ref.proven_non_send, out_ref.reason), ('route_unavailable', True, 'claim_session_unavailable'))
            recs2 = deliv_orch.drain_board_deliveries("board-reval")
            self.assertEqual(recs2[0]['reason'], 'claim_session_unavailable')
            self.assertEqual(gw.dispatched_events, [])

    # ── H1 reminder delivered by recipient's own instance ───────────────────

    def test_h1_reminder_delivered_by_recipient_instance(self) -> None:
        """Orchestrator runner and served recipient in one process; H1 reminder reaches ONLY recipient's model input through recipient's origin; accepted at recipient's post_llm_call; orch gets 0 H1 checks."""
        ho = _import_mod("handoff")
        hs = _import_mod("host_store")
        hd_mod = _import_mod("host_delivery")

        served = self._setup_standard_profiles(
            board="board-h1", tenant="t-h1", base_orch="orch"
        )
        self._create_board("board-h1")
        self._insert_running_card(
            "board-h1",
            task_id="t_66666666",
            assignee="assignee",
            tenant="t-h1",
            run_id=1,
            started_at=BASE_TS,
        )

        # Seed a pending unacked handoff addressed to `recipient`, with initial attempt resolved so reminder is due.
        clock = ho.SyntheticClock(BASE_TS + 100)
        with hs.open_board_store("board-h1", open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            bs.activity_store.sync_task_state(
                "board-h1", "t-h1", "t_66666666", 1, "assignee", "running", "manual:assignee", None
            )
            svc = ho.OfflineHandoffService(bs.activity_store, clock)
            send_ctx = ho.PrincipalContext(
                principal_id="assignee",
                scope=ho.Scope("board-h1", "t-h1", "t_66666666", 1),
            )
            h_res = svc.create_handoff(
                send_ctx,
                ho.HandoffPayload(
                    request_id="req-h1-lr-1",
                    recipient_id="recipient",
                    report_kind="decision",
                    summary="please ack",
                    completed="step 1",
                    remaining="step 2",
                    next_action="ack via kanban_ack",
                ),
            )
            assert h_res.notification.attempt_id is not None
            scan_ctx = ho.PrincipalContext(
                principal_id="assignee",
                scope=ho.Scope("board-h1", "t-h1", "t_66666666", 1),
            )
            svc.record_attempt_result(
                scan_ctx,
                handoff_id=h_res.handoff_id,
                attempt_id=h_res.notification.attempt_id,
                outcome="delivered_unacked",
                detail="initial",
            )

        # Advance past H1 900s cooldown, but keep stale check under 900s? Wait: 100 + 950 = 1050 > 900s.
        # Record progress at BASE_TS+800 so stale check is NOT due while H1 reminder IS due!
        clock.advance(700)  # BASE_TS + 800
        with hs.open_board_store("board-h1", open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            svc = ho.OfflineHandoffService(bs.activity_store, clock)
            prog_ctx = ho.PrincipalContext(
                principal_id="assignee",
                scope=ho.Scope("board-h1", "t-h1", "t_66666666", 1),
            )
            svc.record_progress(prog_ctx, evidence="alive-at-800")

        clock.advance(250)  # BASE_TS + 1050: H1 cooldown elapsed (950s >= 900s), card quiet only 250s (< 900s)!

        stub = _LoopbackOpenAIStub()
        self.addCleanup(stub.close)
        gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
        self.addCleanup(gw.close)
        gw.publish()

        _, _, _, deliv_orch, eng_orch = self._build_instance("orch", clock=clock.now)
        _, _, _, deliv_recip, eng_recip = self._build_instance("recipient", clock=clock.now)

        # Tick orch (runner) first: orch must get ZERO H1 checks (no orchestrator escalation).
        with self._enter_profile("orch"):
            r_orch = eng_orch.run_boards()
        self.assertTrue(r_orch["boards"]["board-h1"]["ok"], r_orch)
        self.assertEqual(stub.requests_for_profile("orch"), [])

        # Tick recipient: recipient's own instance delivers H1 via recipient's origin!
        with self._enter_profile("recipient"):
            r_recip = eng_recip.run_boards()
        h1_scan = r_recip["boards"]["board-h1"]["h1_scan"]
        self.assertTrue(h1_scan["ok"], h1_scan)
        self.assertEqual(len(h1_scan["admitted"]), 1)
        adm = h1_scan["admitted"][0]
        self.assertEqual(adm["delivery_status"], "delivered_unacked")
        self.assertTrue(adm["live_receipt"])
        self.assertEqual(adm["recipient_id"], "recipient")

        # Independent wire proof: ONLY recipient's model input received the H1 check!
        self.assertEqual(len(stub.requests_for_profile("recipient")), 1)
        self.assertEqual(stub.requests_for_profile("orch"), [])
        self.assertEqual(stub.requests_for_profile("assignee"), [])
        recip_input = stub.requests_for_profile("recipient")[0]["user_text"]
        self.assertIn("KMW-CHECK/2 kind=h1 ", recip_input)
        self.assertNotIn("orch=", recip_input)
        self.assertIn(h_res.handoff_id, recip_input)
        self.assertIn("KMW-RECEIPT/2 ", recip_input)

        # H1 delivery target record has handoff_id + attempt_number, target=recipient, no source/nonce/loc/receipt.
        h1_recs = deliv_recip.drain_board_deliveries("board-h1")
        self.assertEqual(len(h1_recs), 1)
        self.assertEqual(h1_recs[0]["kind"], "h1_reminder")
        self.assertEqual(h1_recs[0]["handoff_id"], h_res.handoff_id)
        self.assertEqual(h1_recs[0]["attempt_number"], 2)
        self.assertEqual(h1_recs[0]["target"], "recipient")
        self.assertEqual(h1_recs[0]["status"], "accepted")
        self.assertNotIn("source", h1_recs[0])
        for forbidden_key in ("nonce", "send_nonce", "loc", "receipt", "receipt_id"):
            self.assertNotIn(forbidden_key, h1_recs[0])

    # ── H1 recipient not served -> zero attempts, zero inject calls ─────────

    def test_h1_recipient_not_served_zero_attempts_zero_inject_calls(self) -> None:
        """Unserved H1 recipient -> h1_recipient_not_served diagnostic, zero new attempts, zero inject calls."""
        ho = _import_mod("handoff")
        hs = _import_mod("host_store")

        # Omit `recipient` from served_profiles!
        served = self._setup_standard_profiles(
            board="board-unserv",
            tenant="t-unserv",
            base_orch="orch",
            served=["default", "orch", "assignee", "other"],
        )
        bdir = self._create_board("board-unserv")
        self._insert_running_card(
            "board-unserv",
            task_id="t_77777777",
            assignee="assignee",
            tenant="t-unserv",
            run_id=1,
            started_at=BASE_TS,
        )

        clock = ho.SyntheticClock(BASE_TS + 100)
        with hs.open_board_store("board-unserv", open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            bs.activity_store.sync_task_state(
                "board-unserv", "t-unserv", "t_77777777", 1, "assignee", "running", "manual:assignee", None
            )
            svc = ho.OfflineHandoffService(bs.activity_store, clock)
            send_ctx = ho.PrincipalContext(
                principal_id="assignee",
                scope=ho.Scope("board-unserv", "t-unserv", "t_77777777", 1),
            )
            h_res = svc.create_handoff(
                send_ctx,
                ho.HandoffPayload(
                    request_id="req-unserv-lr",
                    recipient_id="recipient",
                    report_kind="intermediate",
                    summary="to unserved",
                    completed="c",
                    remaining="r",
                    next_action="ack",
                ),
            )
            attempts_before = len(bs.activity_store.list_attempts(h_res.handoff_id))

        clock.advance(400)  # BASE_TS + 500 (< 900s stale)

        stub = _LoopbackOpenAIStub()
        self.addCleanup(stub.close)
        gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
        self.addCleanup(gw.close)
        gw.publish()

        _, _, _, _, eng_orch = self._build_instance("orch", clock=clock.now)
        with self._enter_profile("orch"):
            res = eng_orch.run_boards()

        not_served = res["boards"]["board-unserv"]["h1_recipient_not_served"]
        self.assertEqual(len(not_served), 1)
        self.assertEqual(not_served[0]["reason"], "h1_recipient_not_served")
        self.assertEqual(not_served[0]["recipient_id"], "recipient")
        self.assertEqual(gw.dispatched_events, [])
        self.assertEqual(stub.requests, [])

        eng_orch.shutdown()
        with hs.open_board_store("board-unserv", open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            self.assertEqual(len(bs.activity_store.list_attempts(h_res.handoff_id)), attempts_before)

    # ── Cross-instance isolation + receiver.db single-use nonce ─────────────

    def test_cross_instance_isolation(self) -> None:
        """Two served profiles in one process: other profile's instance never arms/accepts orch's check; a turn of other carrying orch's exact payload gets no context and no accepted; receiver.db blocks nonce reuse."""
        from gateway import session_context
        from hermes_cli import lifecycle

        ho = _import_mod("handoff")
        hp = _import_mod("host_policy")
        hd_mod = _import_mod("host_delivery")
        wd = _import_mod("watchdog")

        served = self._setup_standard_profiles(board="board-iso", tenant="t-iso", base_orch="orch")
        bdir = self._create_board("board-iso")
        self._claim('board-iso', 't_88888888', 't-iso')

        clock = ho.SyntheticClock(BASE_TS + 1200)
        ctx_orch, _, scope_orch, deliv_orch, _ = self._build_instance("orch", clock=clock.now, wait_timeout_seconds=1.0)
        ctx_other, _, scope_other, deliv_other, _ = self._build_instance("other", clock=clock.now, wait_timeout_seconds=1.0)

        cp = _import_mod("card_predicate")
        # Build an in-flight pending stale check in orch, but deliver its payload into a turn of `other`!
        ep_key = cp.EpisodeIdentity(
            board_identity="board-iso",
            tenant="t-iso",
            task_id="t_88888888",
            run_id=1,
            run_started_at=BASE_TS,
            owner="orch",
            last_novel_progress_comment_id=0,
        ).key
        nonce = "aaaa1111bbbb2222cccc3333dddd4444"
        loc = hd_mod.compute_loc(canonical=ep_key, target="orch", nonce=nonce)
        rcpt = hd_mod.compute_receipt(canonical=ep_key, target="orch", nonce=nonce)
        payload = hd_mod.format_check_payload(kind='stale', nonce=nonce, loc=loc)

        other_pre_results: list = []

        def _fake_inject_into_other(content: str, role: str = "user", *, session_key=None, origin=None) -> bool:
            del role, session_key, origin
            # Run hooks in OTHER profile's real PluginManager scope!
            def _other_turn():
                with self._enter_profile("other"):
                    toks = session_context.set_session_vars(
                        platform="slack", chat_id="C-SYN-OTHER", session_id="sess-other", profile="other"
                    )
                    try:
                        res_pre = lifecycle.invoke_hook(
                            "pre_llm_call",
                            session_id="sess-other",
                            turn_id="turn-1",
                            user_message=content,
                            platform="slack",
                        )
                        other_pre_results.extend(res_pre)
                        # Even if the other turn echoes the forged receipt, orch MUST NOT accept!
                        lifecycle.invoke_hook(
                            "post_llm_call",
                            session_id="sess-other",
                            turn_id="turn-1",
                            user_message=content,
                            assistant_response=f"KMW-RECEIPT/2 {rcpt}",
                            platform="slack",
                        )
                    finally:
                        session_context.clear_session_vars(toks)

            t_other = threading.Thread(target=_other_turn, daemon=True)
            t_other.start()
            t_other.join(timeout=5.0)
            return True

        req = wd.DeliveryRequest(
            kind="stale_card",
            board_identity="board-iso",
            tenant="t-iso",
            task_id="t_88888888",
            run_id=1,
            recipient_id='orch',
            route=deliv_orch.resolve_route('orch', 'board-iso', 't-iso', 't_88888888', 1),
            prompt="NEVER",
            episode_key=ep_key,
            send_nonce=nonce,
        )
        from hermes_cli import plugins as hplugins

        marker = object()
        hplugins.publish_gateway_message_host(marker, lambda **kw: True)
        self.addCleanup(hplugins.clear_published_gateway_message_host, marker)

        with patch.object(ctx_orch, "inject_message", side_effect=_fake_inject_into_other):
            with self._enter_profile("orch"):
                out = deliv_orch.deliver(req)

        # Other instance returned no context, and orch timed out with unknown (never accepted).
        self.assertEqual(other_pre_results, [])
        self.assertEqual(out.status, "unknown")
        self.assertFalse(out.live_receipt)

        # Also prove receiver.db single-use nonce blocks re-arming the same nonce in a fresh instance!
        stub = _LoopbackOpenAIStub()
        self.addCleanup(stub.close)
        gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
        self.addCleanup(gw.close)
        gw.publish()

        # First real delivery with nonce_reuse succeeds and inserts into receiver.db.
        nonce_reuse = "bbbb1111cccc2222dddd3333eeee4444"
        req1 = wd.DeliveryRequest(
            kind="stale_card",
            board_identity="board-iso",
            tenant="t-iso",
            task_id="t_88888888",
            run_id=1,
            recipient_id='orch',
            route=deliv_orch.resolve_route('orch', 'board-iso', 't-iso', 't_88888888', 1),
            prompt="NEVER",
            episode_key=ep_key,
            send_nonce=nonce_reuse,
        )
        deliv_orch._wait_timeout_seconds = 90.0
        with self._enter_profile("orch"):
            out1 = deliv_orch.deliver(req1)
        self.assertEqual(out1.status, "accepted")
        self.assertTrue(out1.live_receipt)

        # Second attempt with the SAME nonce (e.g. after reload) is rejected by receiver.db -> timeout -> unknown!
        deliv_orch._wait_timeout_seconds = 3.0
        with self._enter_profile("orch"):
            out2 = deliv_orch.deliver(req1)
        self.assertEqual(out2.status, "unknown")
        self.assertFalse(out2.live_receipt)

    # ── Heartbeat inspection slot only when orchestrator == assignee ───────

    def test_heartbeat_slot_only_when_orchestrator_is_assignee(self) -> None:
        """Heartbeat inspection slot minted ONLY when card assignee == owner, keyed (owner, HERMES_SESSION_ID, board, tenant, task, run), TTL 900s, single use; no slot when orch != assignee."""
        from gateway import session_context

        ho = _import_mod("handoff")
        hp = _import_mod("host_policy")
        wd = _import_mod("watchdog")

        served = self._setup_standard_profiles(board="board-hb", tenant="t-hb", base_orch="orch")
        self._create_board("board-hb")
        # Card 1: assignee != orch -> NO slot minted.
        self._insert_running_card(
            "board-hb", task_id="t_99000001", assignee="assignee", tenant="t-hb", run_id=1, started_at=BASE_TS
        )
        # Card 2: assignee == orch -> slot minted!
        entry = self._claim('board-hb', 't_99000002', 't-hb', 2)

        stub = _LoopbackOpenAIStub()
        self.addCleanup(stub.close)
        gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
        self.addCleanup(gw.close)
        gw.publish()

        clock = ho.SyntheticClock(BASE_TS + 1200)
        _, _, scope_orch, deliv_orch, eng_orch = self._build_instance("orch", clock=clock.now)

        with self._enter_profile("orch"):
            res = eng_orch.run_boards()
        self.assertTrue(res["boards"]["board-hb"]["ok"], res)
        cards = {c["task_id"]: c for c in res["boards"]["board-hb"]["scan"]["cards"]}
        self.assertNotIn('t_99000001', cards)
        self.assertEqual(cards["t_99000002"]["delivery_status"], "accepted")

        orch_sess_id = entry.session_id
        board_svc = eng_orch._held_boards["board-hb"].board_service

        # (a) Card 1 (assignee != orch): NO slot minted in orch's session.
        with self._enter_profile("orch"):
            toks = session_context.set_session_vars(session_id=orch_sess_id, profile="orch")
            try:
                self.assertIsNone(
                    deliv_orch.consume_heartbeat_inspection(
                        board="board-hb", tenant="t-hb", task_id="t_99000001", run_id=1
                    )
                )
            finally:
                session_context.clear_session_vars(toks)

        # (b) Card 2 (assignee == orch): other session gets None (slot remains unconsumed for real session!).
        with self._enter_profile("orch"):
            toks_other = session_context.set_session_vars(session_id="sess-wrong", profile="orch")
            try:
                self.assertIsNone(
                    deliv_orch.consume_heartbeat_inspection(
                        board="board-hb", tenant="t-hb", task_id="t_99000002", run_id=2
                    )
                )
            finally:
                session_context.clear_session_vars(toks_other)

        # Real session consumes slot ONCE via kanban_manual_heartbeat -> succeeds; second call fails!
        with self._enter_profile("orch"):
            toks = session_context.set_session_vars(session_id=orch_sess_id, profile="orch")
            try:
                rt = hp.build_host_h1_runtime(
                    scope_orch,
                    service=board_svc,
                    inspection_resolver=deliv_orch.make_inspection_resolver(
                        board="board-hb", tenant="t-hb", task_id="t_99000002", run_id=2
                    ),
                )
                self.assertIsNotNone(rt)
                coord = wd.H1Coordinator(offline_runtime=rt)
                hb_ok = json.loads(
                    coord.handle_manual_heartbeat(
                        {"board": "board-hb", "task_id": "t_99000002", "run_id": 2, "note": "checked alive"}
                    )
                )
                self.assertTrue(hb_ok["ok"], hb_ok)
                self.assertTrue(hb_ok["heartbeat"]["recorded"])
                self.assertFalse(hb_ok["heartbeat"]["advances_progress"])
                self.assertFalse(hb_ok["heartbeat"]["implies_ack"])
                self.assertFalse(hb_ok["heartbeat"]["renews_ttl"])

                # Second call (slot already consumed) -> fails closed!
                hb_dup = json.loads(
                    coord.handle_manual_heartbeat(
                        {"board": "board-hb", "task_id": "t_99000002", "run_id": 2, "note": "second"}
                    )
                )
                self.assertFalse(hb_dup["ok"])
                self.assertIn(hb_dup["code"], ("validation_error", "unqualified_binding"))
            finally:
                session_context.clear_session_vars(toks)

        # A shorter claim lifetime takes precedence over the slot TTL.
        self._claim('board-hb', 't_99000003', 't-hb', 3)
        clock.advance(10)
        with self._enter_profile("orch"):
            eng_orch.run_boards()
        self.assertIn(('orch', orch_sess_id, 'board-hb', 't-hb', 't_99000003', 3), deliv_orch._inspection_slots)
        clock.advance(290)  # exactly at claim expiry, before the normal slot TTL
        with self._enter_profile("orch"):
            toks = session_context.set_session_vars(session_id=orch_sess_id, profile="orch")
            try:
                self.assertIsNone(
                    deliv_orch.consume_heartbeat_inspection(
                        board="board-hb", tenant="t-hb", task_id="t_99000003", run_id=3
                    )
                )
            finally:
                session_context.clear_session_vars(toks)

    # ── Unmapped or not-served orchestrator -> zero inject calls ────────────

    def test_unmapped_or_not_served_orchestrator_zero_inject_calls(self) -> None:
        """Unmapped (base unset) or not-served orchestrator -> zero inject calls."""
        ho = _import_mod("handoff")

        # Case 1: base unset.
        served = self._setup_standard_profiles(board="board-unmap", tenant="t-unmap", base_orch="")
        self._create_board("board-unmap")
        self._insert_running_card(
            "board-unmap", task_id="t_aa001122", assignee="assignee", tenant="t-unmap", run_id=1, started_at=BASE_TS
        )
        stub = _LoopbackOpenAIStub()
        self.addCleanup(stub.close)
        gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
        self.addCleanup(gw.close)
        gw.publish()

        clock = ho.SyntheticClock(BASE_TS + 1200)
        _, _, _, _, eng_orch = self._build_instance("orch", clock=clock.now)
        with self._enter_profile("orch"):
            r1 = eng_orch.run_boards()
        self.assertEqual(r1["boards"]["board-unmap"]["reason"], "orchestrator_base_unset")
        self.assertEqual(gw.dispatched_events, [])
        self.assertEqual(stub.requests, [])

        # Case 2: orchestrator mapped to `other`, but `other` is NOT in served_profiles.
        self._write_profile_config(
            "default",
            orchestrator_profile="other",
            policy_boards=[{"board": "board-unmap", "tenant": "t-unmap", "activity_tools": True}],
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-DEFAULT"},
        )
        self._write_gateway_state(["default", "orch", "assignee"])
        with self._enter_profile("orch"):
            r2 = eng_orch.run_boards()
        self.assertEqual(r2["boards"]["board-unmap"]["reason"], "orchestrator_not_served")
        self.assertEqual(gw.dispatched_events, [])
        self.assertEqual(stub.requests, [])

    # ── Sink stop pre-check for H1 and stale ───────────────────────────────

    def test_e_s6_2_stop_precheck_h1_and_stale(self) -> None:
        """Stop pre-check: (a) scan_h1_once in flight on unheld board, stop before deliver -> 0 inject calls, instance_stopped, H1 failed; (b) stale reservation committed, stop before deliver -> 0 inject calls, bounded transient record, successor delivers once."""
        ho = _import_mod("handoff")
        hs = _import_mod("host_store")
        hp = _import_mod("host_policy")
        hb = _import_mod("host_board")
        hd_mod = _import_mod("host_delivery")
        wd = _import_mod("watchdog")

        # (a) Unheld H1 scenario: scan_h1_once in flight on unheld board, unload/stop before deliver.
        with self.subTest(case="h1_unheld_unload_before_deliver"):
            served = self._setup_standard_profiles(
                board="board-stop-h1", tenant="t-stop-h1", base_orch="orch"
            )
            self._create_board("board-stop-h1")
            self._insert_running_card(
                "board-stop-h1", task_id="t_bb001122", assignee="assignee", tenant="t-stop-h1", run_id=1, started_at=BASE_TS
            )
            clock = ho.SyntheticClock(BASE_TS + 100)
            with hs.open_board_store("board-stop-h1", open_ledger=False, open_activity=True, open_receiver=False) as bs:
                assert bs.activity_store is not None
                bs.activity_store.sync_task_state(
                    "board-stop-h1", "t-stop-h1", "t_bb001122", 1, "assignee", "running", "manual:assignee", None
                )
                svc = ho.OfflineHandoffService(bs.activity_store, clock)
                send_ctx = ho.PrincipalContext(
                    principal_id="assignee",
                    scope=ho.Scope("board-stop-h1", "t-stop-h1", "t_bb001122", 1),
                )
                h_res = svc.create_handoff(
                    send_ctx,
                    ho.HandoffPayload(
                        request_id="req-stop-h1",
                        recipient_id="recipient",
                        report_kind="decision",
                        summary="s",
                        completed="c",
                        remaining="r",
                        next_action="ack",
                    ),
                )
                assert h_res.notification.attempt_id is not None
                scan_ctx = ho.PrincipalContext(
                    principal_id="assignee",
                    scope=ho.Scope("board-stop-h1", "t-stop-h1", "t_bb001122", 1),
                )
                svc.record_attempt_result(
                    scan_ctx,
                    handoff_id=h_res.handoff_id,
                    attempt_id=h_res.notification.attempt_id,
                    outcome="delivered_unacked",
                    detail="init",
                )
            clock.advance(950)

            stub = _LoopbackOpenAIStub()
            gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
            gw.publish()
            try:
                stopped_flag = {"stopped": False}
                _, _, _, deliv_recip, eng_recip = self._build_instance(
                    "recipient", clock=clock.now, stop_predicate=lambda: stopped_flag["stopped"]
                )
                # Trigger stop right before deliver() is invoked!
                orig_deliver = deliv_recip.deliver

                def _stop_then_deliver(req):
                    eng_recip.stop()
                    stopped_flag["stopped"] = True
                    return orig_deliver(req)

                eng_recip._delivery_sink = _stop_then_deliver
                with self._enter_profile("recipient"):
                    r_h1 = eng_recip.run_boards()

                adm = r_h1["boards"]["board-stop-h1"]["h1_scan"]["admitted"][0]
                self.assertEqual(adm["delivery_status"], "route_unavailable")
                self.assertEqual(adm["attempt_outcome"], "failed")
                self.assertEqual(adm["attempt_detail"], "instance_stopped")
                self.assertEqual(gw.dispatched_events, [])
                self.assertEqual(stub.requests, [])
            finally:
                gw.close()
                stub.close()

        # (b) Stale: reservation committed, stop before deliver -> 0 inject calls, bounded transient record, successor delivers once.
        with self.subTest(case="stale_unload_before_deliver_successor_delivers_once"):
            _clear_host_caches()
            served = self._setup_standard_profiles(board="board-stop-st", tenant="t-stop-st", base_orch="orch")
            self._create_board("board-stop-st")
            self._claim('board-stop-st', 't_cc001122', 't-stop-st')
            stub = _LoopbackOpenAIStub()
            gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
            gw.publish()
            try:
                clock = ho.SyntheticClock(BASE_TS + 1200)
                _, _, _, deliv_a, eng_a = self._build_instance("orch", clock=clock.now)
                orig_deliver_a = deliv_a.deliver

                def _stop_a_before_deliver(req):
                    eng_a.stop()
                    return orig_deliver_a(req)

                eng_a._delivery_sink = _stop_a_before_deliver
                with self._enter_profile("orch"):
                    ra = eng_a.run_boards()

                ca = ra["boards"]["board-stop-st"]["scan"]["cards"][0]
                self.assertEqual(ca["delivery_status"], "unavailable")
                self.assertEqual(ca["committed_ledger_state"], "retry_wait")
                self.assertEqual(gw.dispatched_events, [])
                self.assertEqual(stub.requests, [])
                recs_a = deliv_a.drain_board_deliveries("board-stop-st")
                self.assertEqual(recs_a[0]["reason"], "instance_stopped")

                # Drain old engine A and run successor B after transient backoff -> delivers ONCE!
                eng_a.shutdown()
                clock.advance(600)
                _, _, _, _, eng_b = self._build_instance("orch", clock=clock.now)
                with self._enter_profile("orch"):
                    rb = eng_b.run_boards()
                cb = rb["boards"]["board-stop-st"]["scan"]["cards"][0]
                self.assertEqual(cb["delivery_status"], "accepted")
                self.assertTrue(cb["live_receipt"])
                gw.wait_idle()
                self.assertEqual(len(stub.requests_for_profile("orch")), 1)
            finally:
                gw.close()
                stub.close()

    # ── Compat detectors & static hygiene for host_delivery.py ──────────────

    def test_host_delivery_compat_and_static_hygiene(self) -> None:
        """Compat detectors and static hygiene on host_delivery.py."""
        hd_mod = _import_mod("host_delivery")
        src_path = REPO_ROOT / "host_delivery.py"
        src = src_path.read_text(encoding="utf-8")
        self.assertNotIn("if __package__", src)
        for forbidden in (
            "current_profile_name",
            "HERMES_PROFILE_NAME",
            "HERMES_PROFILE",
            ".dispatcher.lock",
            ".dispatch.lock",
            "kanban_db_connect",
            "a2a_call",
            "PRIVACY_PREFIX",
            "plugins.platforms.a2a",
        ):
            self.assertNotIn(forbidden, src, f"Forbidden symbol {forbidden!r} in host_delivery.py")

        tree = ast.parse(src, filename=str(src_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module in (
                "card_predicate",
                "episode_ledger",
                "handoff",
                "watchdog",
                "host_store",
                "host_board",
                "host_policy",
                "host_driver",
            ):
                self.assertGreater(node.level, 0, f"Must be package-relative: {node.module}")

        self._setup_standard_profiles(board="board-compat", tenant="t-compat", base_orch="orch")
        ctx_orch, _ = self._make_real_ctx("orch")
        with self._enter_profile("orch"):
            summary = hd_mod.check_delivery_host_compat(ctx_orch)
        for name, (ok, reason) in summary.items():
            self.assertTrue(ok, f"Compat check {name!r} failed: {reason}")

    # ── E2E heartbeat via pkg.register + cross-board slot isolation ─────────

    def test_s6b_b_e2e_heartbeat_via_registered_handler_and_cross_board_slot_isolation(self) -> None:
        """Real accepted-receipt path mints heartbeat slot -> registered kanban_manual_heartbeat records once; cross-board, wrong-session, second-call, >900s TTL, and assignee!=owner each refused; no progress/ACK/TTL advance."""
        from gateway import session_context

        pkg = _load_package()
        ho = _import_mod("handoff")
        drv_mod = _import_mod("host_driver")
        hd_mod = _import_mod("host_delivery")

        served = ["default", "orch", "assignee", "recipient", "other"]
        boards_cfg = [
            {"board": "board-hb-a", "tenant": "t-hb-a", "activity_tools": True},
            {"board": "board-hb-b", "tenant": "t-hb-b", "activity_tools": True},
        ]
        self._write_profile_config(
            "default",
            orchestrator_profile="orch",
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-DEFAULT"},
        )
        self._write_profile_config(
            "orch",
            orchestrator_profile="other",
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-ORCH"},
        )
        self._write_profile_config(
            "assignee",
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-ASSIGNEE"},
        )
        self._write_profile_config(
            "recipient",
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-RECIPIENT"},
        )
        self._write_profile_config(
            "other",
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-OTHER"},
        )
        self._write_gateway_state(served)

        self._create_board("board-hb-a")
        self._create_board("board-hb-b")
        # Board A card 1: assignee == orch -> slot minted by real accepted receipt.
        entry = self._claim('board-hb-a', 't_6b100001', 't-hb-a')
        # Board A card 2: foreign claim, no delivery or slot for the observer.
        self._insert_running_card(
            "board-hb-a", task_id="t_6b100002", assignee="assignee", tenant="t-hb-a", run_id=2, started_at=BASE_TS
        )
        # Board B card with SAME task_id and run_id, NOT stale yet (no slot minted on board B).
        self._insert_running_card(
            "board-hb-b", task_id="t_6b100001", assignee="orch", tenant="t-hb-b", run_id=1, started_at=BASE_TS + 1000
        )

        stub = _LoopbackOpenAIStub()
        self.addCleanup(stub.close)
        gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
        self.addCleanup(gw.close)
        gw.publish()

        clock = ho.SyntheticClock(BASE_TS + 1200)
        ctx_orch, _ = self._make_real_ctx("orch")
        reg_calls: list[str] = []
        reg_tools: dict[str, object] = {}
        captured_regs: list[object] = []
        delivery_inits: list[object] = []
        orig_wire = drv_mod.wire_host_driver
        orig_deliv_init = hd_mod.HostDelivery.__init__

        def _capture_tool(**kw):
            reg_calls.append(str(kw["name"]))
            reg_tools[str(kw["name"])] = kw["handler"]

        def _spy_wire(c):
            r = orig_wire(c)
            captured_regs.append(r)
            return r

        def _spy_deliv_init(self_d, *a, **kw):
            delivery_inits.append(self_d)
            return orig_deliv_init(self_d, *a, **kw)

        with self._enter_profile("orch"):
            with (
                patch.object(ctx_orch, "register_tool", side_effect=_capture_tool),
                patch.object(drv_mod, "wire_host_driver", side_effect=_spy_wire),
                patch.object(hd_mod.HostDelivery, "__init__", _spy_deliv_init),
            ):
                pkg.register(ctx_orch)

        self.assertEqual(len(reg_calls), 8, reg_calls)
        self.assertEqual(len(captured_regs), 1)
        self.assertEqual(len(delivery_inits), 1)
        reg = captured_regs[0]
        self.assertTrue(reg.registered)
        self.assertIs(delivery_inits[0], reg.delivery)
        self.addCleanup(reg.unload)

        # Share injected clock across wired engine & delivery before first tick.
        reg.driver._engine._clock = clock.now
        reg.delivery._clock = clock.now

        reg.driver._adapters['slack'] = types.SimpleNamespace(is_connected=True)
        # The verified pre-LLM hook mints the slot, independently of the reply.
        with self._enter_profile("orch"):
            tick_res = reg.driver._engine.run_boards()
        self.assertTrue(tick_res["boards"]["board-hb-a"]["ok"], tick_res)
        cards_a = {c["task_id"]: c for c in tick_res["boards"]["board-hb-a"]["scan"]["cards"]}
        self.assertEqual(cards_a["t_6b100001"]["delivery_status"], "accepted")
        self.assertTrue(cards_a["t_6b100001"]["live_receipt"])
        self.assertNotIn('t_6b100002', cards_a)
        gw.wait_idle()
        self.assertEqual(len(stub.requests_for_profile('orch')), 1)

        orch_sess_id = entry.session_id
        hb_handler = reg_tools["kanban_manual_heartbeat"]
        hoff_handler = reg_tools["kanban_handoff"]

        # Persist a pending unacked handoff on board-hb-a t_6b100001 via registered handler
        # so we can assert heartbeat does not ACK it (and does not advance progress).
        with self._enter_profile("orch"):
            hoff_res = json.loads(
                hoff_handler(
                    {
                        "board": "board-hb-a",
                        "task_id": "t_6b100001",
                        "run_id": 1,
                        "request_id": "req-hb-unacked",
                        "recipient": "recipient",
                        "report": "intermediate",
                        "summary": "pending before heartbeat",
                        "completed": "step 1",
                        "remaining": "step 2",
                        "next_action": "ack",
                    }
                )
            )
        self.assertTrue(hoff_res["ok"], hoff_res)
        hid = hoff_res["persistence"]["handoff_id"]

        # (1) assignee != owner (t_6b100002 on board-hb-a): refused (no slot, no grant).
        with self._enter_profile("orch"):
            toks = session_context.set_session_vars(session_id=orch_sess_id, profile="orch")
            try:
                hb_not_assignee = json.loads(
                    hb_handler(
                        {"board": "board-hb-a", "task_id": "t_6b100002", "run_id": 2, "note": "not-assignee"}
                    )
                )
            finally:
                session_context.clear_session_vars(toks)
        self.assertFalse(hb_not_assignee["ok"])

        # (2) Cross-board isolation: calling registered heartbeat naming board-hb-b (same task_id & run_id)
        #     is refused and NEVER consumes board-hb-a's minted slot.
        with self._enter_profile("orch"):
            toks = session_context.set_session_vars(session_id=orch_sess_id, profile="orch")
            try:
                hb_cross = json.loads(
                    hb_handler(
                        {"board": "board-hb-b", "task_id": "t_6b100001", "run_id": 1, "note": "wrong-board"}
                    )
                )
            finally:
                session_context.clear_session_vars(toks)
        self.assertFalse(hb_cross["ok"])
        self.assertEqual(hb_cross["code"], "validation_error")

        # (3) Another HERMES_SESSION_ID: refused and does not consume orch_sess_id's slot.
        with self._enter_profile("orch"):
            toks_wrong = session_context.set_session_vars(session_id="sess-other-session", profile="orch")
            try:
                hb_wrong_sess = json.loads(
                    hb_handler(
                        {"board": "board-hb-a", "task_id": "t_6b100001", "run_id": 1, "note": "wrong-session"}
                    )
                )
            finally:
                session_context.clear_session_vars(toks_wrong)
        self.assertFalse(hb_wrong_sess["ok"])
        self.assertEqual(hb_wrong_sess["code"], "validation_error")

        # (4) Same HERMES_SESSION_ID on board-hb-a t_6b100001: records ONCE; no progress, no ACK, no TTL renewal.
        with self._enter_profile("orch"):
            toks = session_context.set_session_vars(session_id=orch_sess_id, profile="orch")
            try:
                hb_ok = json.loads(
                    hb_handler(
                        {"board": "board-hb-a", "task_id": "t_6b100001", "run_id": 1, "note": "verified alive"}
                    )
                )
                self.assertTrue(hb_ok["ok"], hb_ok)
                self.assertTrue(hb_ok["heartbeat"]["recorded"])
                self.assertEqual(hb_ok["heartbeat"]["heartbeat_count"], 1)
                self.assertEqual(hb_ok["heartbeat"]["progress_seq"], 0)
                self.assertFalse(hb_ok["heartbeat"]["advances_progress"])
                self.assertFalse(hb_ok["heartbeat"]["implies_ack"])
                self.assertFalse(hb_ok["heartbeat"]["renews_ttl"])
                self.assertFalse(hb_ok["ack"]["acked"])

                # (5) Second call under same session: refused (single-use slot already consumed).
                hb_second = json.loads(
                    hb_handler(
                        {"board": "board-hb-a", "task_id": "t_6b100001", "run_id": 1, "note": "second"}
                    )
                )
                self.assertFalse(hb_second["ok"])
                self.assertEqual(hb_second["code"], "validation_error")
            finally:
                session_context.clear_session_vars(toks)

        # Verify in board-hb-a's service that progress did not advance and pending handoff is still unacked.
        svc_a = reg.driver._engine._held_boards["board-hb-a"].board_service
        snap_a = reg.driver._engine._held_boards["board-hb-a"].board_store.activity_store.get_task_snapshot(
            board_id="board-hb-a", tenant_id="t-hb-a", task_id="t_6b100001"
        )
        self.assertEqual(snap_a.progress_seq, 0)
        self.assertEqual(snap_a.manual_heartbeat_count, 1)
        read_ctx = ho.PrincipalContext(
            principal_id="orch",
            scope=ho.Scope("board-hb-a", "t-hb-a", "t_6b100001", 1),
        )
        self.assertFalse(svc_a.get_handoff(read_ctx, hid).acked)

        # (6) Past 900 s TTL (injected clock): mint fresh slot for t_6b100003, advance +901 s -> refused!
        self._claim('board-hb-a', 't_6b100003', 't-hb-a', 3)
        clock.advance(10)
        with self._enter_profile("orch"):
            tick_ttl = reg.driver._engine.run_boards()
        cards_ttl = {c["task_id"]: c for c in tick_ttl["boards"]["board-hb-a"]["scan"]["cards"]}
        self.assertEqual(cards_ttl["t_6b100003"]["delivery_status"], "accepted")
        self.assertTrue(cards_ttl["t_6b100003"]["live_receipt"])

        clock.advance(901)  # past 900 s TTL
        with self._enter_profile("orch"):
            toks = session_context.set_session_vars(session_id=orch_sess_id, profile="orch")
            try:
                hb_expired = json.loads(
                    hb_handler(
                        {"board": "board-hb-a", "task_id": "t_6b100003", "run_id": 3, "note": "expired"}
                    )
                )
            finally:
                session_context.clear_session_vars(toks)
        self.assertFalse(hb_expired["ok"])
        self.assertEqual(hb_expired["code"], "validation_error")

    # ── Per-board _board_deliveries cap detector ───────────────────────────

    def test_s6b_e_board_deliveries_cap_drops_oldest_and_logs_count(self) -> None:
        """Fixed per-board cap drops oldest entries for unheld boards, logs dropped count, and preserves held-board drain."""
        hd_mod = _import_mod("host_delivery")
        ho = _import_mod("handoff")
        wd = _import_mod("watchdog")

        self.assertTrue(
            hasattr(hd_mod, "MAX_BOARD_DELIVERY_RECORDS"),
            "Expected MAX_BOARD_DELIVERY_RECORDS cap constant on host_delivery",
        )
        cap = hd_mod.MAX_BOARD_DELIVERY_RECORDS
        self.assertIsInstance(cap, int)
        self.assertGreater(cap, 0)

        self._setup_standard_profiles(board="board-cap", tenant="t-cap", base_orch="orch")
        clock = ho.SyntheticClock(BASE_TS + 1200)
        _, _, _, deliv, _ = self._build_instance("orch", clock=clock.now)

        route = wd.VerifiedAssigneeRoute(assignee_id="assignee", route_id="self", channel="inject")
        overflow_k = 5
        with self.assertLogs(hd_mod.__name__, level="WARNING") as warn_logs:
            for idx in range(cap + overflow_k):
                req = wd.DeliveryRequest(
                    kind="stale_card",
                    board_identity="board-unheld-cap",
                    tenant="t-cap",
                    task_id=f"t_{idx:08x}",
                    run_id=1,
                    recipient_id="assignee",
                    route=route,
                    prompt="unused",
                    send_nonce=f"{idx:032x}",
                    episode_key=f"board-unheld-cap:t-cap:t_{idx:08x}:1:0:1700700000",
                )
                deliv._record_delivery_event(
                    request=req,
                    target="orch",
                    source="base",
                    status="route_unavailable",
                    reason="test_cap",
                )

        retained = deliv.peek_board_deliveries("board-unheld-cap")
        self.assertEqual(len(retained), cap)
        # Drop-oldest: retained entries are the newest `cap` items (indices overflow_k .. cap + overflow_k - 1).
        self.assertEqual(retained[0]["task"], f"t_{overflow_k:08x}")
        self.assertEqual(retained[-1]["task"], f"t_{cap + overflow_k - 1:08x}")

        joined_warn = "\n".join(warn_logs.output)
        self.assertIn("board-unheld-cap", joined_warn)
        self.assertIn(f"dropped={overflow_k}", joined_warn)

        # Held-board drain behaviour unchanged when <= cap.
        for idx in range(3):
            req = wd.DeliveryRequest(
                kind="stale_card",
                board_identity="board-held-cap",
                tenant="t-cap",
                task_id=f"t_aa00000{idx}",
                run_id=1,
                recipient_id="assignee",
                route=route,
                prompt="unused",
                send_nonce=f"{idx:032x}",
                episode_key=f"board-held-cap:t-cap:t_aa00000{idx}:1:0:1700700000",
            )
            deliv._record_delivery_event(
                request=req,
                target="orch",
                source="base",
                status="accepted",
                reason="ok",
            )
        drained = deliv.drain_board_deliveries("board-held-cap")
        self.assertEqual([d["task"] for d in drained], ["t_aa000000", "t_aa000001", "t_aa000002"])
        self.assertEqual(deliv.drain_board_deliveries("board-held-cap"), [])

    # ── Genuine held-board delivery buffer preservation & release transition ──

    @contextmanager
    def _capture_logger_warnings(self, logger_name: str):
        """Capture WARNING+ messages for `logger_name` without requiring any log emission."""
        import logging

        target_logger = logging.getLogger(logger_name)
        captured: list[str] = []

        class _WarnCollector(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                if record.levelno >= logging.WARNING:
                    captured.append(record.getMessage())

        handler = _WarnCollector(level=logging.WARNING)
        old_handlers = list(target_logger.handlers)
        old_level = target_logger.level
        old_propagate = target_logger.propagate
        target_logger.handlers = [handler]
        target_logger.setLevel(logging.WARNING)
        target_logger.propagate = False
        try:
            yield captured
        finally:
            target_logger.handlers = old_handlers
            target_logger.setLevel(old_level)
            target_logger.propagate = old_propagate

    def test_s6br_n3_genuine_held_board_preserves_cap_plus_k_and_caps_after_release(self) -> None:
        """Genuinely held board via wire_host_driver preserves cap+k distinct diagnostics in order with no drop/warning, second drain empty, cross-board unheld caps independently, and release transitions to unheld cap/drop-oldest with logged/reset count."""
        from hermes_cli import plugins as hplugins

        hd_mod = _import_mod("host_delivery")
        drv_mod = _import_mod("host_driver")
        ho = _import_mod("handoff")
        wd = _import_mod("watchdog")

        cap = hd_mod.MAX_BOARD_DELIVERY_RECORDS
        overflow_k = 5
        total_held = cap + overflow_k

        served = ["default", "orch", "assignee", "recipient", "other"]
        boards_cfg = [
            {"board": "board-held-bf", "tenant": "t-held-bf", "activity_tools": True},
            {"board": "board-unheld-bf", "tenant": "t-unheld-bf", "activity_tools": True},
        ]
        self._write_profile_config(
            "default",
            orchestrator_profile="orch",
            overrides={"board-unheld-bf": "other"},
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-DEFAULT"},
        )
        self._write_profile_config(
            "orch",
            orchestrator_profile="other",
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-ORCH"},
        )
        self._write_profile_config(
            "assignee",
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-ASSIGNEE"},
        )
        self._write_profile_config(
            "recipient",
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-RECIPIENT"},
        )
        self._write_profile_config(
            "other",
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-OTHER"},
        )
        self._write_gateway_state(served)

        self._create_board("board-held-bf")
        self._create_board("board-unheld-bf")

        # Publish a gateway that returns False without waiting for a receipt.
        inject_calls: list[dict] = []
        marker = object()
        hplugins.publish_gateway_message_host(
            marker,
            lambda **kw: (inject_calls.append(kw), False)[1],
        )
        self.addCleanup(hplugins.clear_published_gateway_message_host, marker)

        clock = ho.SyntheticClock(BASE_TS + 1200)
        ctx_orch, _ = self._make_real_ctx("orch")
        with self._enter_profile("orch"):
            reg = drv_mod.wire_host_driver(ctx_orch)
        self.assertTrue(reg.registered, reg)
        assert reg.driver is not None and reg.delivery is not None and reg.unload is not None
        self.addCleanup(reg.unload)
        reg.driver._engine._clock = clock.now
        reg.delivery._clock = clock.now

        # Acquire genuine hold on board-held-bf via the real wired engine; board-unheld-bf stays unheld.
        with self._enter_profile("orch"):
            tick = reg.driver._engine.run_boards()
        self.assertTrue(tick["ok"], tick)
        held_rep = tick["boards"]["board-held-bf"]
        self.assertTrue(held_rep["ok"], held_rep)
        self.assertTrue(held_rep["held"], held_rep)
        self.assertIn("board-held-bf", reg.driver._engine._held_boards)
        self.assertNotIn("board-unheld-bf", reg.driver._engine._held_boards)
        self.assertEqual(reg.delivery.drain_board_deliveries("board-held-bf"), [])

        route = wd.VerifiedAssigneeRoute(assignee_id='orch', route_id='self', channel='inject')

        # Phase A: under genuine hold, cap+k distinct diagnostics drain intact & ordered once with no warning, then empty.
        expected_phase_a = [f"t_a0{idx:06x}" for idx in range(total_held)]
        with self._capture_logger_warnings(hd_mod.__name__) as phase_a_warns:
            with self._enter_profile("orch"):
                for idx, tid in enumerate(expected_phase_a):
                    self._claim('board-held-bf', tid, 't-held-bf', idx + 1)
                    req = wd.DeliveryRequest(
                        kind="stale_card",
                        board_identity="board-held-bf",
                        tenant="t-held-bf",
                        task_id=tid,
                        run_id=idx + 1,
                        recipient_id='orch',
                        route=route,
                        prompt="unused",
                        send_nonce=f"a0{idx:030x}",
                        episode_key=f"board-held-bf:t-held-bf:{tid}:{idx + 1}:0:{BASE_TS}",
                    )
                    out = reg.delivery.deliver(req)
                    self.assertEqual(out.status, "unknown")

        self.assertEqual(len(inject_calls), total_held)
        drained_a = reg.delivery.drain_board_deliveries("board-held-bf")
        self.assertEqual(
            len(drained_a),
            total_held,
            f"Held board lost delivery diagnostics: got {len(drained_a)} expected {total_held}",
        )
        self.assertEqual([d["task"] for d in drained_a], expected_phase_a)
        self.assertTrue(
            all(d["board"] == "board-held-bf" and d["status"] == "unknown" for d in drained_a)
        )
        self.assertEqual(
            phase_a_warns,
            [],
            f"Unexpected cap warning on genuinely held board: {phase_a_warns}",
        )
        self.assertEqual(reg.delivery.drain_board_deliveries("board-held-bf"), [])

        # Phase B: while board-held-bf remains held and board-unheld-bf is unheld on the same instance,
        # held board accumulates cap+k with zero warnings/drops while unheld board caps/drops independently.
        unheld_overflow = 4
        expected_held_b = [f"t_b0{idx:06x}" for idx in range(total_held)]
        expected_unheld_b = [f"t_c0{idx:06x}" for idx in range(cap + unheld_overflow)]
        with self._capture_logger_warnings(hd_mod.__name__) as mixed_warns:
            with self._enter_profile("orch"):
                for idx, tid in enumerate(expected_held_b):
                    run = total_held + idx + 1
                    self._claim('board-held-bf', tid, 't-held-bf', run)
                    req = wd.DeliveryRequest(
                        kind="stale_card",
                        board_identity="board-held-bf",
                        tenant="t-held-bf",
                        task_id=tid,
                        run_id=run,
                        recipient_id='orch',
                        route=route,
                        prompt="unused",
                        send_nonce=f"a1{idx:030x}",
                        episode_key=f"board-held-bf:t-held-bf:{tid}:{run}:0:{BASE_TS}",
                    )
                    out = reg.delivery.deliver(req)
                    self.assertEqual(out.status, "unknown")
                for idx, tid in enumerate(expected_unheld_b):
                    req = wd.DeliveryRequest(
                        kind="stale_card",
                        board_identity="board-unheld-bf",
                        tenant="t-unheld-bf",
                        task_id=tid,
                        run_id=idx + 1,
                        recipient_id="assignee",
                        route=route,
                        prompt="unused",
                        send_nonce=f"b2{idx:030x}",
                        episode_key=f"board-unheld-bf:t-unheld-bf:{tid}:{idx + 1}:0:{BASE_TS}",
                    )
                    out = reg.delivery.deliver(req)
                    self.assertEqual(out.status, "route_unavailable")
                    self.assertEqual(out.reason, 'target_not_owner')

        held_drained = reg.delivery.drain_board_deliveries("board-held-bf")
        self.assertEqual(len(held_drained), total_held)
        self.assertEqual([d["task"] for d in held_drained], expected_held_b)
        self.assertEqual(reg.delivery.drain_board_deliveries("board-held-bf"), [])
        self.assertFalse(
            any("board-held-bf" in msg for msg in mixed_warns),
            f"Held board must not emit cap warning: {mixed_warns}",
        )

        # Unheld board buffer is intact (no cross-board leak from draining held board) and drop-oldest capped.
        unheld_peek = reg.delivery.peek_board_deliveries("board-unheld-bf")
        self.assertEqual(len(unheld_peek), cap)
        self.assertEqual([d["task"] for d in unheld_peek], expected_unheld_b[unheld_overflow:])
        joined_mixed_warns = "\n".join(mixed_warns)
        self.assertIn("board-unheld-bf", joined_mixed_warns)
        self.assertIn(f"dropped={unheld_overflow}", joined_mixed_warns)
        unheld_drained = reg.delivery.drain_board_deliveries("board-unheld-bf")
        self.assertEqual([d["task"] for d in unheld_drained], expected_unheld_b[unheld_overflow:])
        self.assertEqual(reg.delivery.drain_board_deliveries("board-unheld-bf"), [])

        # Phase C: genuine release (held -> unheld) enforces cap, drops oldest, logs count, and resets on drain.
        release_res = reg.driver._engine.drain("board-held-bf", blocking=True)
        self.assertTrue(release_res["released"], release_res)
        self.assertNotIn("board-held-bf", reg.driver._engine._held_boards)

        expected_rel1 = [f"t_d0{idx:06x}" for idx in range(cap + overflow_k)]
        with self._capture_logger_warnings(hd_mod.__name__) as rel1_warns:
            with self._enter_profile("orch"):
                for idx, tid in enumerate(expected_rel1):
                    req = wd.DeliveryRequest(
                        kind="stale_card",
                        board_identity="board-held-bf",
                        tenant="t-held-bf",
                        task_id=tid,
                        run_id=idx + 1,
                        recipient_id="assignee",
                        route=route,
                        prompt="unused",
                        send_nonce=f"c3{idx:030x}",
                        episode_key=f"board-held-bf:t-held-bf:{tid}:{idx + 1}:0:{BASE_TS}",
                    )
                    reg.delivery.deliver(req)

        rel1_drained = reg.delivery.drain_board_deliveries("board-held-bf")
        self.assertEqual(len(rel1_drained), cap)
        self.assertEqual([d["task"] for d in rel1_drained], expected_rel1[overflow_k:])
        rel1_warn_text = "\n".join(rel1_warns)
        self.assertIn("board-held-bf", rel1_warn_text)
        self.assertIn(f"dropped={overflow_k}", rel1_warn_text)
        self.assertEqual(reg.delivery.drain_board_deliveries("board-held-bf"), [])

        # Second unheld burst after drain starts dropped count fresh (proving reset).
        second_overflow = 2
        expected_rel2 = [f"t_d1{idx:06x}" for idx in range(cap + second_overflow)]
        with self._capture_logger_warnings(hd_mod.__name__) as rel2_warns:
            with self._enter_profile("orch"):
                for idx, tid in enumerate(expected_rel2):
                    req = wd.DeliveryRequest(
                        kind="stale_card",
                        board_identity="board-held-bf",
                        tenant="t-held-bf",
                        task_id=tid,
                        run_id=idx + 1,
                        recipient_id="assignee",
                        route=route,
                        prompt="unused",
                        send_nonce=f"d4{idx:030x}",
                        episode_key=f"board-held-bf:t-held-bf:{tid}:{idx + 1}:0:{BASE_TS}",
                    )
                    reg.delivery.deliver(req)

        rel2_drained = reg.delivery.drain_board_deliveries("board-held-bf")
        self.assertEqual(len(rel2_drained), cap)
        self.assertEqual([d["task"] for d in rel2_drained], expected_rel2[second_overflow:])
        rel2_warn_text = "\n".join(rel2_warns)
        self.assertIn("board-held-bf", rel2_warn_text)
        self.assertIn(f"dropped={second_overflow}", rel2_warn_text)
        self.assertNotIn(f"dropped={overflow_k + second_overflow}", rel2_warn_text)
        self.assertEqual(reg.delivery.drain_board_deliveries("board-held-bf"), [])

    def test_s6br_n3_transitions_unheld_to_held_and_release_without_prior_drain(self) -> None:
        """unheld->held clears stale drop count; held->unheld without prior drain trims excess back to cap on next unheld record with accurate dropped count."""
        from hermes_cli import plugins as hplugins

        hd_mod = _import_mod("host_delivery")
        drv_mod = _import_mod("host_driver")
        ho = _import_mod("handoff")
        wd = _import_mod("watchdog")

        cap = hd_mod.MAX_BOARD_DELIVERY_RECORDS
        extra_k = 3

        served = ["default", "orch", "assignee", "recipient", "other"]
        boards_cfg = [
            {"board": "board-trans-bf", "tenant": "t-trans-bf", "activity_tools": True},
        ]
        self._write_profile_config(
            "default",
            orchestrator_profile="orch",
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-DEFAULT"},
        )
        self._write_profile_config(
            "orch",
            orchestrator_profile="other",
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-ORCH"},
        )
        self._write_profile_config(
            "assignee",
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-ASSIGNEE"},
        )
        self._write_profile_config(
            "recipient",
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-RECIPIENT"},
        )
        self._write_profile_config(
            "other",
            allow_gateway_injection=True,
            policy_boards=boards_cfg,
            self_delivery_origin={"platform": "slack", "chat_id": "C-SYN-OTHER"},
        )
        self._write_gateway_state(served)
        self._create_board("board-trans-bf")

        marker = object()
        hplugins.publish_gateway_message_host(marker, lambda **kw: False)
        self.addCleanup(hplugins.clear_published_gateway_message_host, marker)

        clock = ho.SyntheticClock(BASE_TS + 1200)
        ctx_orch, _ = self._make_real_ctx("orch")
        with self._enter_profile("orch"):
            reg = drv_mod.wire_host_driver(ctx_orch)
        self.assertTrue(reg.registered, reg)
        assert reg.driver is not None and reg.delivery is not None and reg.unload is not None
        self.addCleanup(reg.unload)
        reg.driver._engine._clock = clock.now
        reg.delivery._clock = clock.now

        route = wd.VerifiedAssigneeRoute(assignee_id="assignee", route_id="self", channel="inject")

        # Step 1: before first run_boards(), board-trans-bf is unheld -> cap + drop oldest + dropped=3.
        self.assertNotIn("board-trans-bf", reg.driver._engine._held_boards)
        expected_pre = [f"t_e0{idx:06x}" for idx in range(cap + extra_k)]
        with self._capture_logger_warnings(hd_mod.__name__) as pre_warns:
            with self._enter_profile("orch"):
                for idx, tid in enumerate(expected_pre):
                    req = wd.DeliveryRequest(
                        kind="stale_card",
                        board_identity="board-trans-bf",
                        tenant="t-trans-bf",
                        task_id=tid,
                        run_id=idx + 1,
                        recipient_id="assignee",
                        route=route,
                        prompt="unused",
                        send_nonce=f"e5{idx:030x}",
                        episode_key=f"board-trans-bf:t-trans-bf:{tid}:{idx + 1}:0:{BASE_TS}",
                    )
                    reg.delivery.deliver(req)
        pre_peek = reg.delivery.peek_board_deliveries("board-trans-bf")
        self.assertEqual(len(pre_peek), cap)
        self.assertEqual([d["task"] for d in pre_peek], expected_pre[extra_k:])
        pre_warn_text = "\n".join(pre_warns)
        self.assertIn("board-trans-bf", pre_warn_text)
        self.assertIn(f"dropped={extra_k}", pre_warn_text)

        # Step 2: run_boards() genuinely acquires board-trans-bf (unheld -> held) and drains.
        with self._enter_profile("orch"):
            tick = reg.driver._engine.run_boards()
        self.assertTrue(tick["boards"]["board-trans-bf"]["held"], tick)
        self.assertIn("board-trans-bf", reg.driver._engine._held_boards)
        self.assertEqual(reg.delivery.drain_board_deliveries("board-trans-bf"), [])

        # Step 3: while held, accumulate cap+3 diagnostics WITHOUT draining -> all cap+3 kept in order, 0 warnings.
        expected_held = [f"t_f0{idx:06x}" for idx in range(cap + extra_k)]
        with self._capture_logger_warnings(hd_mod.__name__) as held_warns:
            with self._enter_profile("orch"):
                for idx, tid in enumerate(expected_held):
                    req = wd.DeliveryRequest(
                        kind="stale_card",
                        board_identity="board-trans-bf",
                        tenant="t-trans-bf",
                        task_id=tid,
                        run_id=idx + 1,
                        recipient_id="assignee",
                        route=route,
                        prompt="unused",
                        send_nonce=f"f6{idx:030x}",
                        episode_key=f"board-trans-bf:t-trans-bf:{tid}:{idx + 1}:0:{BASE_TS}",
                    )
                    reg.delivery.deliver(req)
        held_peek = reg.delivery.peek_board_deliveries("board-trans-bf")
        self.assertEqual(
            len(held_peek),
            cap + extra_k,
            f"Held board lost delivery diagnostics before release: got {len(held_peek)} expected {cap + extra_k}",
        )
        self.assertEqual([d["task"] for d in held_peek], expected_held)
        self.assertEqual(held_warns, [], f"Held board must not warn: {held_warns}")

        # Step 4: release WITHOUT calling drain_board_deliveries, then record 1 unheld event.
        # Buffer must trim oldest (extra_k + 1) entries back to cap and log dropped=(extra_k + 1), not stale sum.
        release_res = reg.driver._engine.drain("board-trans-bf", blocking=True)
        self.assertTrue(release_res["released"], release_res)
        self.assertNotIn("board-trans-bf", reg.driver._engine._held_boards)

        with self._capture_logger_warnings(hd_mod.__name__) as post_warns:
            with self._enter_profile("orch"):
                req_after = wd.DeliveryRequest(
                    kind="stale_card",
                    board_identity="board-trans-bf",
                    tenant="t-trans-bf",
                    task_id="t_f1000999",
                    run_id=999,
                    recipient_id="assignee",
                    route=route,
                    prompt="unused",
                    send_nonce="ff" + "0" * 30,
                    episode_key=f"board-trans-bf:t-trans-bf:t_f1000999:999:0:{BASE_TS}",
                )
                reg.delivery.deliver(req_after)

        post_drained = reg.delivery.drain_board_deliveries("board-trans-bf")
        self.assertEqual(len(post_drained), cap)
        self.assertEqual([d["task"] for d in post_drained], expected_held[extra_k + 1 :] + ["t_f1000999"])
        post_warn_text = "\n".join(post_warns)
        self.assertIn("board-trans-bf", post_warn_text)
        self.assertIn(f"dropped={extra_k + 1}", post_warn_text)
        self.assertNotIn(f"dropped={2 * extra_k + 1}", post_warn_text)
        self.assertEqual(reg.delivery.drain_board_deliveries("board-trans-bf"), [])

    def test_s6br3_n3_deferred_unload_keeps_held_diagnostics_until_actual_release(self) -> None:
        """Real unload during in-flight delivery defers release; stopped-yet-held board preserves all cap+1 diagnostics through status drain with no drop warning, then releases, fences new sends, and enforces unheld cap/drop/reset."""
        from hermes_cli import plugins as hplugins

        hd_mod = _import_mod("host_delivery")
        drv_mod = _import_mod("host_driver")
        hb = _import_mod("host_board")
        ho = _import_mod("handoff")
        el = _import_mod("episode_ledger")
        wd = _import_mod("watchdog")

        cap = hd_mod.MAX_BOARD_DELIVERY_RECORDS
        board = "board-defstop-bf"
        tenant = "t-defstop-bf"
        prefill_ids = [f"t_de{idx:06x}" for idx in range(cap)]
        final_task_id = f"t_de{cap:06x}"

        self._setup_standard_profiles(board=board, tenant=tenant, base_orch="orch")
        bdir = self._create_board(board)
        self._claim(board, final_task_id, tenant)

        route = wd.VerifiedAssigneeRoute(assignee_id="assignee", route_id="self", channel="inject")
        inject_calls: list[dict] = []
        in_inject = threading.Event()
        release_inject = threading.Event()
        self.addCleanup(release_inject.set)

        reg_box: list[object] = []

        def _fake_inject(**kw) -> bool:
            inject_calls.append(kw)
            reg_ref = reg_box[0]
            # Synthetic prefill of 256 ordered distinct diagnostics under genuine hold before stop/result.
            for idx, tid in enumerate(prefill_ids):
                pre_req = wd.DeliveryRequest(
                    kind="stale_card",
                    board_identity=board,
                    tenant=tenant,
                    task_id=tid,
                    run_id=idx + 1,
                    recipient_id="assignee",
                    route=route,
                    prompt="unused",
                    send_nonce=f"aa{idx:030x}",
                    episode_key=f"{board}:{tenant}:{tid}:{idx + 1}:0:{BASE_TS}",
                )
                reg_ref.delivery._record_delivery_event(
                    request=pre_req,
                    target="orch",
                    source="base",
                    status="transient_non_send",
                    reason="gateway_injection_unavailable",
                )
            in_inject.set()
            release_inject.wait(timeout=30.0)
            return False

        marker = object()
        hplugins.publish_gateway_message_host(marker, _fake_inject)
        self.addCleanup(hplugins.clear_published_gateway_message_host, marker)

        clock = ho.SyntheticClock(BASE_TS + 1200)
        ctx_orch, _ = self._make_real_ctx("orch")
        with self._enter_profile("orch"):
            reg = drv_mod.wire_host_driver(ctx_orch)
        self.assertTrue(reg.registered, reg)
        assert reg.driver is not None and reg.delivery is not None and reg.unload is not None
        reg_box.append(reg)
        self.addCleanup(reg.unload)
        reg.driver._engine._clock = clock.now
        reg.delivery._clock = clock.now

        fake_adapter = types.SimpleNamespace(is_connected=True)
        reg.driver._adapters['slack'] = fake_adapter

        async def _scenario() -> None:
            with self._enter_profile("orch"):
                task = asyncio.create_task(
                    reg.driver.run(fake_adapter),
                    name="kmw-runner",
                )
            reg.driver.attach_task(task)
            try:
                self.assertTrue(
                    await asyncio.to_thread(in_inject.wait, 30.0),
                    "in-flight delivery did not reach fake adapter inject operation",
                )

                # Before unload: running, held, and buffer holds the 256 prefilled diagnostics.
                self.assertFalse(reg.driver.stopped)
                self.assertFalse(reg.driver._engine.stopped)
                self.assertFalse(reg.delivery._is_stopped())
                self.assertIn(board, reg.driver._engine.held_boards)
                self.assertEqual(len(reg.delivery.peek_board_deliveries(board)), cap)

                # Real unload while fake adapter inject operation is in flight -> actual deferred shutdown.
                reg.unload()
                shut_deferred = reg.driver._last_shutdown_result
                self.assertIsInstance(shut_deferred, dict)
                self.assertTrue(shut_deferred["deferred"], shut_deferred)
                self.assertTrue(shut_deferred["boards"][board]["deferred"], shut_deferred)
                self.assertFalse(shut_deferred["boards"][board]["released"], shut_deferred)
                self.assertFalse(reg.driver.drained)

                # Let cancelled driver task run its finally (also deferred while scan_lock is occupied).
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                self.assertFalse(reg.driver.drained)

                # Prove stopped yet genuinely held (engine + delivery stopped, runner.lock + accessors live).
                self.assertTrue(reg.driver.stopped)
                self.assertTrue(reg.driver._engine.stopped)
                self.assertTrue(reg.delivery._is_stopped())
                self.assertIn(board, reg.driver._engine.held_boards)
                self.assertIsNotNone(reg.delivery._held_service_accessor(board))
                self.assertIsNotNone(reg.delivery._held_activity_accessor(board))

                probe_busy = hb.acquire_board_runner_lock(
                    board,
                    profile="other",
                    instance="probe-deferred",
                    clock=clock.now,
                )
                if probe_busy.acquired and probe_busy.lease is not None:
                    probe_busy.lease.release()
                self.assertFalse(probe_busy.acquired)
                self.assertEqual(probe_busy.reason, "runner_contended")

                # Unblock in-flight delivery -> final outcome recorded, status drain writes scan-status.json,
                # then worker-finally completes deferred shutdown and releases lock.
                release_inject.set()
                worker_done = await asyncio.to_thread(reg.driver._tick_lock.acquire, True, 30.0)
                self.assertTrue(worker_done, "worker thread did not complete drain within timeout")
                reg.driver._tick_lock.release()
            finally:
                release_inject.set()
                reg.unload()
                if not task.done():
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass
                if await asyncio.to_thread(reg.driver._tick_lock.acquire, True, 30.0):
                    reg.driver._tick_lock.release()

        with self._capture_logger_warnings(hd_mod.__name__) as scan_warns:
            asyncio.run(_scenario())

        # Actual status drain wrote all 257 ordered diagnostics including the final in-flight outcome.
        status_path = bdir / "hermes-kanban-manual" / "scan-status.json"
        self.assertTrue(status_path.is_file(), f"Missing scan-status.json at {status_path}")
        status_doc = json.loads(status_path.read_text(encoding="utf-8"))
        drained_deliveries = status_doc.get("deliveries")
        self.assertIsInstance(drained_deliveries, list)
        self.assertEqual(
            len(drained_deliveries),
            cap + 1,
            f"Deferred-stop held board truncated delivery diagnostics at status drain: "
            f"got {len(drained_deliveries)} expected {cap + 1}",
        )
        self.assertEqual([d["task"] for d in drained_deliveries], prefill_ids + [final_task_id])

        final_rec = drained_deliveries[-1]
        self.assertEqual(final_rec["kind"], "stale_card")
        self.assertEqual(final_rec["board"], board)
        self.assertEqual(final_rec["task"], final_task_id)
        self.assertEqual(final_rec["run"], 1)
        self.assertEqual(final_rec["target"], "orch")
        self.assertNotIn('source', final_rec)
        self.assertEqual(final_rec["status"], "unknown")
        self.assertEqual(final_rec["reason"], "inject_returned_false")
        for secret_key in ("nonce", "send_nonce", "loc", "receipt", "receipt_id"):
            self.assertNotIn(secret_key, final_rec)

        self.assertEqual(len(inject_calls), 1)
        self.assertEqual(
            scan_warns,
            [],
            f"Unexpected cap/drop warning during deferred-stop held scan: {scan_warns}",
        )
        self.assertEqual(reg.delivery.drain_board_deliveries(board), [])

        # Verify actual release completed after status drain.
        self.assertTrue(reg.driver.drained)
        shut_final = reg.driver._last_shutdown_result
        self.assertIsInstance(shut_final, dict)
        self.assertFalse(shut_final["deferred"], shut_final)
        self.assertTrue(shut_final["boards"][board]["released"], shut_final)
        self.assertNotIn(board, reg.driver._engine.held_boards)
        self.assertIsNone(reg.delivery._held_service_accessor(board))
        self.assertIsNone(reg.delivery._held_activity_accessor(board))

        probe_after = hb.acquire_board_runner_lock(
            board,
            profile="other",
            instance="probe-released",
            clock=clock.now,
        )
        if probe_after.acquired and probe_after.lease is not None:
            probe_after.lease.release()
        self.assertTrue(probe_after.acquired, f"runner.lock not acquirable after release: {probe_after}")

        ledger_path = bdir / "hermes-kanban-manual" / "ledger.db"
        conn = sqlite3.connect(str(ledger_path))
        self.addCleanup(conn.close)
        diag = el.read_diagnostics(conn, shard_id=f"kmw:{board}")
        self.assertEqual(len(diag.shards), 1)
        self.assertEqual(diag.shards[0].state, "quiesced")

        # After actual release: new sends remain fenced (instance_stopped, 0 extra injects)
        # and unheld suffix cap / dropped count / reset apply cleanly.
        overflow_1 = 4
        burst1_ids = [f"t_df{idx:06x}" for idx in range(cap + overflow_1)]
        with self._capture_logger_warnings(hd_mod.__name__) as burst1_warns:
            with self._enter_profile("orch"):
                for idx, tid in enumerate(burst1_ids):
                    req = wd.DeliveryRequest(
                        kind="stale_card",
                        board_identity=board,
                        tenant=tenant,
                        task_id=tid,
                        run_id=idx + 1,
                        recipient_id="assignee",
                        route=route,
                        prompt="unused",
                        send_nonce=f"bb{idx:030x}",
                        episode_key=f"{board}:{tenant}:{tid}:{idx + 1}:0:{BASE_TS}",
                    )
                    out = reg.delivery.deliver(req)
                    self.assertEqual(out.status, "route_unavailable")
                    self.assertEqual(out.reason, "instance_stopped")
                    self.assertTrue(out.proven_non_send)

        self.assertEqual(len(inject_calls), 1)
        burst1_drained = reg.delivery.drain_board_deliveries(board)
        self.assertEqual(len(burst1_drained), cap)
        self.assertEqual([d["task"] for d in burst1_drained], burst1_ids[overflow_1:])
        self.assertTrue(
            all(d["status"] == "route_unavailable" and d["reason"] == "instance_stopped" for d in burst1_drained)
        )
        burst1_warn_text = "\n".join(burst1_warns)
        self.assertIn(board, burst1_warn_text)
        self.assertIn(f"dropped={overflow_1}", burst1_warn_text)
        self.assertEqual(reg.delivery.drain_board_deliveries(board), [])

        overflow_2 = 2
        burst2_ids = [f"t_e1{idx:06x}" for idx in range(cap + overflow_2)]
        with self._capture_logger_warnings(hd_mod.__name__) as burst2_warns:
            with self._enter_profile("orch"):
                for idx, tid in enumerate(burst2_ids):
                    req = wd.DeliveryRequest(
                        kind="stale_card",
                        board_identity=board,
                        tenant=tenant,
                        task_id=tid,
                        run_id=idx + 1,
                        recipient_id="assignee",
                        route=route,
                        prompt="unused",
                        send_nonce=f"cc{idx:030x}",
                        episode_key=f"{board}:{tenant}:{tid}:{idx + 1}:0:{BASE_TS}",
                    )
                    out = reg.delivery.deliver(req)
                    self.assertEqual(out.status, "route_unavailable")
                    self.assertEqual(out.reason, "instance_stopped")
                    self.assertTrue(out.proven_non_send)

        self.assertEqual(len(inject_calls), 1)
        burst2_drained = reg.delivery.drain_board_deliveries(board)
        self.assertEqual(len(burst2_drained), cap)
        self.assertEqual([d["task"] for d in burst2_drained], burst2_ids[overflow_2:])
        burst2_warn_text = "\n".join(burst2_warns)
        self.assertIn(board, burst2_warn_text)
        self.assertIn(f"dropped={overflow_2}", burst2_warn_text)
        self.assertNotIn(f"dropped={overflow_1 + overflow_2}", burst2_warn_text)
        self.assertEqual(reg.delivery.drain_board_deliveries(board), [])

    # ── Registered unacked handoff -> recipient due scan tests ──────────────

    def test_s7_p5_registered_unacked_handoff_due_scan_reaches_recipient(self) -> None:
        """Actual registered kanban_handoff creation (no manual settlement, no extra sender grants) through recipient due scan at >=900s must admit and deliver a reminder."""
        pkg = _load_package()
        ho = _import_mod("handoff")
        hp = _import_mod("host_policy")
        hs = _import_mod("host_store")
        drv_mod = _import_mod("host_driver")

        board = "board-rhnd"
        tenant = "t-rhnd"
        task_id = "t_57000001"
        served = self._setup_standard_profiles(
            board=board,
            tenant=tenant,
            base_orch="orch",
        )
        self._create_board(board)
        self._insert_running_card(
            board,
            task_id=task_id,
            assignee="assignee",
            tenant=tenant,
            run_id=1,
            started_at=BASE_TS,
        )

        stub = _LoopbackOpenAIStub()
        self.addCleanup(stub.close)
        gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
        self.addCleanup(gw.close)
        gw.publish()

        clock = ho.SyntheticClock(BASE_TS + 100)
        orig_wire = drv_mod.wire_host_driver

        # Register real plugin handlers for assignee and recipient (no manual settlement, no extra grants).
        ctx_assignee, _ = self._make_real_ctx("assignee")
        assignee_tools: dict[str, object] = {}
        assignee_regs: list[object] = []
        with self._enter_profile("assignee"):
            with (
                patch.object(ctx_assignee, "register_tool", side_effect=lambda **kw: assignee_tools.__setitem__(str(kw["name"]), kw["handler"])),
                patch.object(drv_mod, "wire_host_driver", side_effect=lambda c: (assignee_regs.append(orig_wire(c)), assignee_regs[-1])[1]),
            ):
                pkg.register(ctx_assignee)
        self.assertEqual(len(assignee_regs), 1)
        reg_assignee = assignee_regs[0]
        self.assertTrue(reg_assignee.registered, reg_assignee)
        self.addCleanup(reg_assignee.unload)
        reg_assignee.driver._engine._clock = clock.now
        reg_assignee.delivery._clock = clock.now

        ctx_recip, _ = self._make_real_ctx("recipient")
        recip_tools: dict[str, object] = {}
        recip_regs: list[object] = []
        with self._enter_profile("recipient"):
            with (
                patch.object(ctx_recip, "register_tool", side_effect=lambda **kw: recip_tools.__setitem__(str(kw["name"]), kw["handler"])),
                patch.object(drv_mod, "wire_host_driver", side_effect=lambda c: (recip_regs.append(orig_wire(c)), recip_regs[-1])[1]),
            ):
                pkg.register(ctx_recip)
        self.assertEqual(len(recip_regs), 1)
        reg_recip = recip_regs[0]
        self.assertTrue(reg_recip.registered, reg_recip)
        self.addCleanup(reg_recip.unload)
        reg_recip.driver._engine._clock = clock.now
        reg_recip.delivery._clock = clock.now

        # Observe assignee's actual resolved principal (no plugin grants).
        with self._enter_profile("assignee"):
            scope_assignee = hp.PluginScope.capture_at_register(ctx_assignee)
            pol_assignee = hp.load_policy(scope_assignee, at_register=False, check_session=True)
            self.assertTrue(pol_assignee.ok and pol_assignee.policy is not None, pol_assignee)
            pres = hp.resolve_principal_for(
                scope_assignee,
                pol_assignee.policy,
                board=board,
                task_id=task_id,
                run_id=1,
            )
            self.assertTrue(pres.ok and pres.principal is not None, pres)
            self.assertFalse(hasattr(pres.principal, "grants"))
            self.assertEqual(pres.principal.principal_id, "assignee")

            # Actual registered handoff creation by assignee (NO manual settlement, NO extra grants).
            hoff_res = json.loads(
                assignee_tools["kanban_handoff"](
                    {
                        "board": board,
                        "task_id": task_id,
                        "run_id": 1,
                        "request_id": "req-rhnd-reg-1",
                        "recipient": "recipient",
                        "report": "decision",
                        "summary": "registered unacked handoff needing due reminder",
                        "completed": "step 1",
                        "remaining": "step 2",
                        "next_action": "ack via kanban_ack",
                    }
                )
            )
        self.assertTrue(hoff_res["ok"], hoff_res)
        hid = hoff_res["persistence"]["handoff_id"]

        # Read committed attempts BEFORE recipient due scan.
        with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            attempts_before = bs.activity_store.list_attempts(hid)

        # Keep stale-card quiet window < 900s via registered kanban_progress, then reach >= 900s for H1 reminder.
        clock.advance(700)  # BASE_TS + 800
        with self._enter_profile("assignee"):
            prog_res = json.loads(
                assignee_tools["kanban_progress"](
                    {
                        "board": board,
                        "task_id": task_id,
                        "run_id": 1,
                        "evidence": "alive-at-800-rhnd",
                    }
                )
            )
        self.assertTrue(prog_res["ok"], prog_res)

        clock.advance(250)  # BASE_TS + 1050 (950s >= 900s since creation at BASE_TS + 100)

        # Failure to open the claimant ledger must not starve unrelated H1 delivery.
        self._claim(board, 't_57000002', tenant, 2, 'recipient')
        engine = reg_recip.driver._engine
        open_store = engine._open_board_store

        def fail_ledger(slug, **kw):
            if kw['open_ledger']:
                raise OSError('owner ledger unavailable')
            return open_store(slug, **kw)

        with self._enter_profile('recipient'), patch.object(engine, '_open_board_store', side_effect=fail_ledger):
            r_recip = engine.run_boards()
        self.assertEqual(r_recip['boards'][board]['owner_scan']['code'], 'owner_scan_failed')

        # Read committed attempts AFTER recipient due scan.
        with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            attempts_after = bs.activity_store.list_attempts(hid)

        # Gather ALL observations before discriminating assertions.
        h1_scan = r_recip["boards"][board]["h1_scan"]
        decision = h1_scan["decisions"].get(hid)
        admitted_list = h1_scan["admitted"]
        new_attempts = attempts_after[len(attempts_before) :]
        history_empty_before = len(attempts_before) == 0
        before_tuples = [
            (a.attempt_id, a.attempt_number, a.attempt_kind, a.status, a.admitted_at, a.resolved_at, a.outcome_detail)
            for a in attempts_before
        ]
        after_tuples = [
            (a.attempt_id, a.attempt_number, a.attempt_kind, a.status, a.admitted_at, a.resolved_at, a.outcome_detail)
            for a in attempts_after
        ]
        recip_reqs = stub.requests_for_profile("recipient")
        orch_reqs = stub.requests_for_profile("orch")
        assignee_reqs = stub.requests_for_profile("assignee")

        obs = (
            f"handoff_notification={hoff_res['notification']!r} "
            f"history_empty_before={history_empty_before} "
            f"attempts_before({len(attempts_before)})={before_tuples!r} "
            f"attempts_after({len(attempts_after)})={after_tuples!r} "
            f"new_attempts_count={len(new_attempts)} "
            f"h1_decision={decision!r} "
            f"admitted_count={len(admitted_list)} "
            f"recip_dispatch_count={len(recip_reqs)} "
            f"gw_dispatched_count={len(gw.dispatched_events)}"
        )

        # Non-discriminating setup/authority checks.
        self.assertTrue(h1_scan["ok"] and h1_scan["scanned"], obs)

        # Discriminating behavioral assertions (required unacked reminder flow at >=900s).
        self.assertGreaterEqual(
            len(new_attempts),
            1,
            f"First eligible recipient due scan at >=900s committed zero NEW attempts "
            f"(history_empty_before={history_empty_before}); {obs}",
        )
        self.assertEqual(len(admitted_list), 1, obs)
        self.assertEqual(len(recip_reqs), 1, obs)
        self.assertEqual(len(gw.dispatched_events), 1, obs)
        self.assertEqual(admitted_list[0]["delivery_status"], "delivered_unacked", obs)
        self.assertTrue(admitted_list[0]["live_receipt"], obs)
        self.assertEqual(orch_reqs, [], obs)
        self.assertEqual(assignee_reqs, [], obs)

    def test_s7_p5_controls_settled_positive_and_ack_suppression(self) -> None:
        """Handoff controls: (a) ordinary service handoff + explicit attempt #1 settlement unblocks recipient due reminder at >=900s with 1 new attempt and 1 verified dispatch; (b) registered kanban_handoff + registered kanban_ack suppresses reminder with 0 new attempts (non-empty history) and reason='acked'."""
        pkg = _load_package()
        ho = _import_mod("handoff")
        hs = _import_mod("host_store")
        drv_mod = _import_mod("host_driver")
        orig_wire = drv_mod.wire_host_driver

        # (a) Settled positive control: ordinary service handoff creation + explicit attempt #1 settlement.
        with self.subTest(control="settled_positive_control"):
            board = "board-rhnd-pos"
            tenant = "t-rhnd-pos"
            task_id = "t_57000002"
            served = self._setup_standard_profiles(
                board=board,
                tenant=tenant,
                base_orch="orch",
            )
            self._create_board(board)
            self._insert_running_card(
                board, task_id=task_id, assignee="assignee", tenant=tenant, run_id=1, started_at=BASE_TS
            )

            stub = _LoopbackOpenAIStub()
            gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
            gw.publish()
            reg_recip = None
            try:
                clock = ho.SyntheticClock(BASE_TS + 100)
                ctx_recip, _ = self._make_real_ctx("recipient")
                r_regs: list[object] = []
                with self._enter_profile("recipient"):
                    with (
                        patch.object(ctx_recip, "register_tool", side_effect=lambda **kw: None),
                        patch.object(drv_mod, "wire_host_driver", side_effect=lambda c: (r_regs.append(orig_wire(c)), r_regs[-1])[1]),
                    ):
                        pkg.register(ctx_recip)
                reg_recip = r_regs[0]
                reg_recip.driver._engine._clock = clock.now
                reg_recip.delivery._clock = clock.now

                # Ordinary OfflineHandoffService creation + explicit manual settlement (ONLY in positive control).
                with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
                    assert bs.activity_store is not None
                    bs.activity_store.sync_task_state(
                        board, tenant, task_id, 1, "assignee", "running", "manual:assignee", None
                    )
                    svc = ho.OfflineHandoffService(bs.activity_store, clock)
                    send_ctx = ho.PrincipalContext(
                        principal_id="assignee",
                        scope=ho.Scope(board, tenant, task_id, 1),
                    )
                    h_res = svc.create_handoff(
                        send_ctx,
                        ho.HandoffPayload(
                            request_id="req-rhnd-pos-1",
                            recipient_id="recipient",
                            report_kind="decision",
                            summary="positive control handoff",
                            completed="c",
                            remaining="r",
                            next_action="ack",
                        ),
                    )
                    hid = h_res.handoff_id
                    att1_id = h_res.notification.attempt_id
                    self.assertIsNotNone(att1_id)
                    assert att1_id is not None
                    scan_ctx = ho.PrincipalContext(
                        principal_id="assignee",
                        scope=ho.Scope(board, tenant, task_id, 1),
                    )
                    rec = svc.record_attempt_result(
                        scan_ctx,
                        handoff_id=hid,
                        attempt_id=att1_id,
                        outcome="delivered_unacked",
                        detail="control_settled",
                    )
                    self.assertTrue(rec.applied, rec)
                    attempts_before = bs.activity_store.list_attempts(hid)

                self.assertEqual(len(attempts_before), 1)
                self.assertEqual(attempts_before[0].status, "delivered_unacked")

                clock.advance(700)
                with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
                    assert bs.activity_store is not None
                    svc = ho.OfflineHandoffService(bs.activity_store, clock)
                    prog_ctx = ho.PrincipalContext(
                        principal_id="assignee",
                        scope=ho.Scope(board, tenant, task_id, 1),
                    )
                    self.assertTrue(svc.record_progress(prog_ctx, evidence="pos-alive-800").advanced)
                clock.advance(250)  # 950s >= 900s

                with self._enter_profile("recipient"):
                    r_recip = reg_recip.driver._engine.run_boards()

                with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
                    assert bs.activity_store is not None
                    attempts_after = bs.activity_store.list_attempts(hid)

                new_attempts = attempts_after[len(attempts_before) :]
                h1_scan = r_recip["boards"][board]["h1_scan"]
                self.assertTrue(h1_scan["ok"] and h1_scan["scanned"], h1_scan)
                self.assertEqual(len(attempts_before), 1)
                self.assertEqual(len(new_attempts), 1)
                self.assertEqual(new_attempts[0].attempt_number, 2)
                self.assertEqual(new_attempts[0].attempt_kind, "reminder")
                self.assertEqual(new_attempts[0].status, "delivered_unacked")
                self.assertEqual(len(h1_scan["admitted"]), 1)
                self.assertEqual(h1_scan["decisions"][hid]["reason"], "reminder_admitted")
                self.assertEqual(h1_scan["admitted"][0]["delivery_status"], "delivered_unacked")
                self.assertTrue(h1_scan["admitted"][0]["live_receipt"])
                self.assertEqual(len(stub.requests_for_profile("recipient")), 1)
                self.assertEqual(stub.requests_for_profile("orch"), [])
                self.assertEqual(stub.requests_for_profile("assignee"), [])
            finally:
                if reg_recip is not None:
                    reg_recip.unload()
                gw.close()
                stub.close()

        # (b) ACK suppression control: registered handoff ACKed via registered kanban_ack -> 0 NEW attempts, reason='acked'.
        with self.subTest(control="ack_suppression_via_registered_ack"):
            _clear_host_caches()
            board = "board-rhnd-ack"
            tenant = "t-rhnd-ack"
            task_id = "t_57000003"
            served = self._setup_standard_profiles(
                board=board,
                tenant=tenant,
                base_orch="orch",
            )
            self._create_board(board)
            self._insert_running_card(
                board, task_id=task_id, assignee="assignee", tenant=tenant, run_id=1, started_at=BASE_TS
            )

            stub = _LoopbackOpenAIStub()
            gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
            gw.publish()
            reg_assignee = None
            reg_recip = None
            try:
                clock = ho.SyntheticClock(BASE_TS + 100)
                ctx_assignee, _ = self._make_real_ctx("assignee")
                assignee_tools: dict[str, object] = {}
                a_regs: list[object] = []
                with self._enter_profile("assignee"):
                    with (
                        patch.object(ctx_assignee, "register_tool", side_effect=lambda **kw: assignee_tools.__setitem__(str(kw["name"]), kw["handler"])),
                        patch.object(drv_mod, "wire_host_driver", side_effect=lambda c: (a_regs.append(orig_wire(c)), a_regs[-1])[1]),
                    ):
                        pkg.register(ctx_assignee)
                reg_assignee = a_regs[0]
                reg_assignee.driver._engine._clock = clock.now
                reg_assignee.delivery._clock = clock.now

                ctx_recip, _ = self._make_real_ctx("recipient")
                recip_tools: dict[str, object] = {}
                r_regs: list[object] = []
                with self._enter_profile("recipient"):
                    with (
                        patch.object(ctx_recip, "register_tool", side_effect=lambda **kw: recip_tools.__setitem__(str(kw["name"]), kw["handler"])),
                        patch.object(drv_mod, "wire_host_driver", side_effect=lambda c: (r_regs.append(orig_wire(c)), r_regs[-1])[1]),
                    ):
                        pkg.register(ctx_recip)
                reg_recip = r_regs[0]
                reg_recip.driver._engine._clock = clock.now
                reg_recip.delivery._clock = clock.now

                with self._enter_profile("assignee"):
                    hoff_res = json.loads(
                        assignee_tools["kanban_handoff"](
                            {
                                "board": board,
                                "task_id": task_id,
                                "run_id": 1,
                                "request_id": "req-rhnd-ack-1",
                                "recipient": "recipient",
                                "report": "decision",
                                "summary": "ack suppression control handoff",
                                "completed": "c",
                                "remaining": "r",
                                "next_action": "ack",
                            }
                        )
                    )
                self.assertTrue(hoff_res["ok"], hoff_res)
                hid = hoff_res["persistence"]["handoff_id"]
                att1_id = hoff_res["notification"]["attempt_id"]
                self.assertIsNotNone(att1_id)

                clock.advance(50)
                with self._enter_profile("recipient"):
                    ack_res = json.loads(
                        recip_tools["kanban_ack"](
                            {
                                "board": board,
                                "task_id": task_id,
                                "run_id": 1,
                                "handoff_id": hid,
                            }
                        )
                    )
                self.assertTrue(ack_res["ok"], ack_res)
                self.assertTrue(ack_res["ack"]["acked"], ack_res)

                with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
                    assert bs.activity_store is not None
                    attempts_before = bs.activity_store.list_attempts(hid)

                clock.advance(950)  # >= 900s past creation
                with self._enter_profile("recipient"):
                    r_recip = reg_recip.driver._engine.run_boards()

                with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
                    assert bs.activity_store is not None
                    attempts_after = bs.activity_store.list_attempts(hid)

                new_attempts = attempts_after[len(attempts_before) :]
                h1_scan = r_recip["boards"][board]["h1_scan"]
                self.assertTrue(h1_scan["ok"] and h1_scan["scanned"], h1_scan)
                self.assertEqual(len(attempts_before), 1, "Control history must be non-empty before scan")
                self.assertEqual(len(new_attempts), 0, "ACKed handoff must commit zero NEW attempts")
                self.assertEqual(h1_scan["admitted"], [])
                self.assertEqual(h1_scan["decisions"][hid]["reason"], "acked")
                self.assertEqual(stub.requests_for_profile("recipient"), [])
                self.assertEqual(gw.dispatched_events, [])
            finally:
                if reg_recip is not None:
                    reg_recip.unload()
                if reg_assignee is not None:
                    reg_assignee.unload()
                gw.close()
                stub.close()

    def test_s7_p5_fences_genuine_in_flight_unknown_cap_and_cooldown(self) -> None:
        """Reminder fences: genuine in_flight reminder, prior unknown outcome, 900s cooldown boundary, and MAX_TOTAL_ATTEMPTS=3 cap all fail closed with no new send path."""
        from hermes_cli import plugins as hplugins

        ho = _import_mod("handoff")
        hp = _import_mod("host_policy")
        hs = _import_mod("host_store")
        drv_mod = _import_mod("host_driver")
        wd = _import_mod("watchdog")

        def _make_recip_engine(clock_fn, dispatched: list[tuple[str, str, int | None]]):
            ctx_r, _ = self._make_real_ctx("recipient")
            with self._enter_profile("recipient"):
                scope_r = hp.PluginScope.capture_at_register(ctx_r)
            eng = drv_mod.HostDriverEngine(
                scope=scope_r,
                orchestrator_resolver=hp.build_root_orchestrator_resolver(),
                clock=clock_fn,
                dispatcher_guard=lambda: (True, "ok"),
                route_resolver=lambda expected_assignee, b, t, tid, rid: wd.VerifiedAssigneeRoute(
                    assignee_id=expected_assignee, route_id="self", channel="inject", authority_verified=True
                ),
                delivery_sink=lambda req: (
                    dispatched.append((req.kind, str(req.handoff_id), req.attempt_number)),
                    wd.DeliveryOutcome(
                        status="accepted",
                        receipt_id="b" * 64,
                        send_nonce=req.send_nonce,
                        proven_non_send=False,
                        reason="synthetic_delivered_unacked",
                        live_receipt=False,
                    ),
                )[1],
            )
            return eng

        # (1) Genuine in_flight reminder fence: active in_flight attempt #2 blocks new admission even at >=900s.
        with self.subTest(fence="genuine_in_flight"):
            _clear_host_caches()
            board, tenant, task_id = "board-rhnd-f1", "t-rhnd-f1", "t_57000011"
            self._setup_standard_profiles(board=board, tenant=tenant, base_orch="orch")
            self._create_board(board)
            self._insert_running_card(board, task_id=task_id, assignee="assignee", tenant=tenant, run_id=1, started_at=BASE_TS)

            marker = object()
            hplugins.publish_gateway_message_host(marker, lambda **kw: False)
            try:
                clock = ho.SyntheticClock(BASE_TS + 100)
                with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
                    assert bs.activity_store is not None
                    bs.activity_store.sync_task_state(
                        board, tenant, task_id, 1, "assignee", "running", "manual:assignee", None
                    )
                    svc = ho.OfflineHandoffService(bs.activity_store, clock)
                    send_ctx = ho.PrincipalContext("assignee", ho.Scope(board, tenant, task_id, 1))
                    scan_ctx = ho.PrincipalContext("assignee", ho.Scope(board, tenant, task_id, 1))
                    h_res = svc.create_handoff(
                        send_ctx,
                        ho.HandoffPayload("req-f1", "recipient", "decision", "s", "c", "r", "ack"),
                    )
                    hid = h_res.handoff_id
                    assert h_res.notification.attempt_id is not None
                    svc.record_attempt_result(scan_ctx, handoff_id=hid, attempt_id=h_res.notification.attempt_id, outcome="delivered_unacked", detail="init")
                    clock.advance(ho.REMINDER_COOLDOWN_SECONDS)
                    # Genuinely admit attempt #2 and leave it in_flight.
                    att2 = svc.admit_reminder(scan_ctx, hid)
                    self.assertTrue(att2.admitted and att2.attempt_number == 2, att2)
                    attempts_before = bs.activity_store.list_attempts(hid)

                clock.advance(ho.REMINDER_COOLDOWN_SECONDS + 50)
                dispatched: list[tuple[str, str, int | None]] = []
                eng = _make_recip_engine(clock.now, dispatched)
                try:
                    with self._enter_profile("recipient"):
                        r_scan = eng.run_boards()
                finally:
                    eng.shutdown(blocking=True)

                with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
                    assert bs.activity_store is not None
                    attempts_after = bs.activity_store.list_attempts(hid)

                h1_scan = r_scan["boards"][board]["h1_scan"]
                self.assertEqual(len(attempts_before), 2)
                self.assertEqual(len(attempts_after), 2)
                self.assertEqual(attempts_after[-1].status, "in_flight")
                self.assertEqual(h1_scan["admitted"], [])
                self.assertEqual(h1_scan["decisions"][hid]["reason"], "in_flight")
                self.assertEqual(dispatched, [])
            finally:
                hplugins.clear_published_gateway_message_host(marker)

        # (2) Prior unknown outcome fence: zero dispatches, fenced as unresolved_unknown / prior_attempt_unknown.
        with self.subTest(fence="unknown_fence"):
            _clear_host_caches()
            board, tenant, task_id = "board-rhnd-f2", "t-rhnd-f2", "t_57000012"
            self._setup_standard_profiles(board=board, tenant=tenant, base_orch="orch")
            self._create_board(board)
            self._insert_running_card(board, task_id=task_id, assignee="assignee", tenant=tenant, run_id=1, started_at=BASE_TS)

            marker = object()
            hplugins.publish_gateway_message_host(marker, lambda **kw: False)
            try:
                clock = ho.SyntheticClock(BASE_TS + 100)
                with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
                    assert bs.activity_store is not None
                    bs.activity_store.sync_task_state(
                        board, tenant, task_id, 1, "assignee", "running", "manual:assignee", None
                    )
                    svc = ho.OfflineHandoffService(bs.activity_store, clock)
                    send_ctx = ho.PrincipalContext("assignee", ho.Scope(board, tenant, task_id, 1))
                    scan_ctx = ho.PrincipalContext("assignee", ho.Scope(board, tenant, task_id, 1))
                    h_res = svc.create_handoff(
                        send_ctx,
                        ho.HandoffPayload("req-f2", "recipient", "decision", "s", "c", "r", "ack"),
                    )
                    hid = h_res.handoff_id
                    assert h_res.notification.attempt_id is not None
                    svc.record_attempt_result(scan_ctx, handoff_id=hid, attempt_id=h_res.notification.attempt_id, outcome="unknown", detail="uncertain_delivery")
                    attempts_before = bs.activity_store.list_attempts(hid)

                clock.advance(ho.REMINDER_COOLDOWN_SECONDS + 50)
                dispatched = []
                eng = _make_recip_engine(clock.now, dispatched)
                try:
                    with self._enter_profile("recipient"):
                        r_scan = eng.run_boards()
                finally:
                    eng.shutdown(blocking=True)

                with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
                    assert bs.activity_store is not None
                    attempts_after = bs.activity_store.list_attempts(hid)

                h1_scan = r_scan["boards"][board]["h1_scan"]
                self.assertEqual(len(attempts_before), 1)
                self.assertEqual(attempts_before[0].status, "unknown")
                self.assertEqual(len(attempts_after), 1)
                self.assertEqual(dispatched, [], "Prior unknown attempt must never dispatch a new send")
                self.assertEqual(h1_scan["admitted"], [])
                dec = h1_scan["decisions"][hid]
                self.assertFalse(dec["admitted"])
                self.assertEqual(dec["reason"], "unresolved_unknown")
                self.assertEqual(dec["delivery_status"], "unresolved_unknown")
                self.assertEqual(dec["attempt_outcome"], "unknown")
                self.assertFalse(dec["delivered"])
            finally:
                hplugins.clear_published_gateway_message_host(marker)

        # (3) Cooldown (<900s vs ==900s) and MAX_TOTAL_ATTEMPTS=3 cap fences.
        with self.subTest(fence="cooldown_and_attempt_cap"):
            _clear_host_caches()
            board, tenant, task_id = "board-rhnd-f3", "t-rhnd-f3", "t_57000013"
            self._setup_standard_profiles(board=board, tenant=tenant, base_orch="orch")
            self._create_board(board)
            self._insert_running_card(board, task_id=task_id, assignee="assignee", tenant=tenant, run_id=1, started_at=BASE_TS)

            marker = object()
            hplugins.publish_gateway_message_host(marker, lambda **kw: False)
            try:
                clock = ho.SyntheticClock(BASE_TS + 100)
                with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
                    assert bs.activity_store is not None
                    bs.activity_store.sync_task_state(
                        board, tenant, task_id, 1, "assignee", "running", "manual:assignee", None
                    )
                    svc = ho.OfflineHandoffService(bs.activity_store, clock)
                    send_ctx = ho.PrincipalContext("assignee", ho.Scope(board, tenant, task_id, 1))
                    scan_ctx = ho.PrincipalContext("assignee", ho.Scope(board, tenant, task_id, 1))
                    h_res = svc.create_handoff(
                        send_ctx,
                        ho.HandoffPayload("req-f3", "recipient", "decision", "s", "c", "r", "ack"),
                    )
                    hid = h_res.handoff_id
                    assert h_res.notification.attempt_id is not None
                    svc.record_attempt_result(scan_ctx, handoff_id=hid, attempt_id=h_res.notification.attempt_id, outcome="delivered_unacked", detail="init")

                dispatched = []
                eng = _make_recip_engine(clock.now, dispatched)
                try:
                    # At +899s (< 900s cooldown): 0 NEW attempts, reason='cooldown', 0 dispatches.
                    clock.advance(ho.REMINDER_COOLDOWN_SECONDS - 1)
                    with self._enter_profile("recipient"):
                        r_cool = eng.run_boards()
                    with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
                        assert bs.activity_store is not None
                        att_cool = bs.activity_store.list_attempts(hid)
                    self.assertEqual(len(att_cool), 1)
                    self.assertEqual(r_cool["boards"][board]["h1_scan"]["admitted"], [])
                    self.assertEqual(r_cool["boards"][board]["h1_scan"]["decisions"][hid]["reason"], "cooldown")
                    self.assertEqual(len(dispatched), 0)

                    # At +900s (== 900s boundary): reminder #1 (attempt #2) admitted and dispatched.
                    clock.advance(1)
                    with self._enter_profile("recipient"):
                        r_due1 = eng.run_boards()
                    with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
                        assert bs.activity_store is not None
                        att_due1 = bs.activity_store.list_attempts(hid)
                    self.assertEqual(len(att_due1), 2)
                    self.assertEqual(att_due1[-1].attempt_number, 2)
                    self.assertEqual(att_due1[-1].attempt_kind, "reminder")
                    self.assertEqual(r_due1["boards"][board]["h1_scan"]["decisions"][hid]["reason"], "reminder_admitted")
                    self.assertEqual(len(dispatched), 1)

                    # At +1800s: reminder #2 (attempt #3 = MAX_TOTAL_ATTEMPTS) admitted and dispatched.
                    clock.advance(ho.REMINDER_COOLDOWN_SECONDS)
                    with self._enter_profile("recipient"):
                        r_due2 = eng.run_boards()
                    with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
                        assert bs.activity_store is not None
                        att_due2 = bs.activity_store.list_attempts(hid)
                    self.assertEqual(len(att_due2), ho.MAX_TOTAL_ATTEMPTS)
                    self.assertEqual(att_due2[-1].attempt_number, 3)
                    self.assertEqual(r_due2["boards"][board]["h1_scan"]["decisions"][hid]["reason"], "reminder_admitted")
                    self.assertEqual(len(dispatched), 2)

                    # At +2700s: MAX_TOTAL_ATTEMPTS cap reached -> 0 NEW attempts, reason='attempt_cap', 0 new dispatches.
                    clock.advance(ho.REMINDER_COOLDOWN_SECONDS)
                    with self._enter_profile("recipient"):
                        r_cap = eng.run_boards()
                    with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
                        assert bs.activity_store is not None
                        att_cap = bs.activity_store.list_attempts(hid)
                    self.assertEqual(len(att_cap), ho.MAX_TOTAL_ATTEMPTS)
                    self.assertEqual(r_cap["boards"][board]["h1_scan"]["admitted"], [])
                    self.assertEqual(r_cap["boards"][board]["h1_scan"]["decisions"][hid]["reason"], "attempt_cap")
                    self.assertEqual(len(dispatched), 2)
                finally:
                    eng.shutdown(blocking=True)
            finally:
                hplugins.clear_published_gateway_message_host(marker)

    def test_s7_p5_registered_initial_receipt_state_replay_and_due_dispatch(self) -> None:
        """Registered kanban_handoff commits immediate #1 failed/route_unavailable in creation tx, replay makes no mutation, cooldown blocks <900s, and due scan at 900s sends exactly one #2 without duplicate."""
        pkg = _load_package()
        ho = _import_mod("handoff")
        hp = _import_mod("host_policy")
        hs = _import_mod("host_store")
        drv_mod = _import_mod("host_driver")

        board = "board-rhnd-init"
        tenant = "t-rhnd-init"
        task_id = "t_57000004"
        served = self._setup_standard_profiles(
            board=board,
            tenant=tenant,
            base_orch="orch",
        )
        self._create_board(board)
        self._insert_running_card(
            board, task_id=task_id, assignee="assignee", tenant=tenant, run_id=1, started_at=BASE_TS
        )

        stub = _LoopbackOpenAIStub()
        self.addCleanup(stub.close)
        gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
        self.addCleanup(gw.close)
        gw.publish()

        t_create = BASE_TS + 100
        clock = ho.SyntheticClock(t_create)
        orig_wire = drv_mod.wire_host_driver

        ctx_assignee, _ = self._make_real_ctx("assignee")
        assignee_tools: dict[str, object] = {}
        assignee_regs: list[object] = []
        with self._enter_profile("assignee"):
            with (
                patch.object(ctx_assignee, "register_tool", side_effect=lambda **kw: assignee_tools.__setitem__(str(kw["name"]), kw["handler"])),
                patch.object(drv_mod, "wire_host_driver", side_effect=lambda c: (assignee_regs.append(orig_wire(c)), assignee_regs[-1])[1]),
            ):
                pkg.register(ctx_assignee)
        reg_assignee = assignee_regs[0]
        self.addCleanup(reg_assignee.unload)
        reg_assignee.driver._engine._clock = clock.now
        reg_assignee.delivery._clock = clock.now

        ctx_recip, _ = self._make_real_ctx("recipient")
        recip_regs: list[object] = []
        with self._enter_profile("recipient"):
            with (
                patch.object(ctx_recip, "register_tool", side_effect=lambda **kw: None),
                patch.object(drv_mod, "wire_host_driver", side_effect=lambda c: (recip_regs.append(orig_wire(c)), recip_regs[-1])[1]),
            ):
                pkg.register(ctx_recip)
        reg_recip = recip_regs[0]
        self.addCleanup(reg_recip.unload)
        reg_recip.driver._engine._clock = clock.now
        reg_recip.delivery._clock = clock.now

        handoff_args = {
            "board": board,
            "task_id": task_id,
            "run_id": 1,
            "request_id": "req-rhnd-init-1",
            "recipient": "recipient",
            "report": "decision",
            "summary": "registered handoff initial receipt and replay check",
            "completed": "step 1",
            "remaining": "step 2",
            "next_action": "ack via kanban_ack",
        }

        with self._enter_profile("assignee"):
            scope_assignee = hp.PluginScope.capture_at_register(ctx_assignee)
            pol_assignee = hp.load_policy(scope_assignee, at_register=False, check_session=True)
            self.assertTrue(pol_assignee.ok and pol_assignee.policy is not None, pol_assignee)
            pres = hp.resolve_principal_for(
                scope_assignee,
                pol_assignee.policy,
                board=board,
                task_id=task_id,
                run_id=1,
            )
            self.assertTrue(pres.ok and pres.principal is not None, pres)
            self.assertFalse(hasattr(pres.principal, "grants"))
            self.assertEqual(pres.principal.principal_id, "assignee")
            hoff_res = json.loads(assignee_tools["kanban_handoff"](handoff_args))

        self.assertTrue(hoff_res["ok"], hoff_res)
        hid = hoff_res["persistence"]["handoff_id"]
        origin_cid = hoff_res["persistence"]["comment_id"]

        # Independently re-read committed SQLite state immediately after creation.
        with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            attempts_initial = bs.activity_store.list_attempts(hid)

        # Idempotent replay at later clock must not mutate committed attempt state.
        clock.advance(50)  # BASE_TS + 150
        with self._enter_profile("assignee"):
            replay_res = json.loads(assignee_tools["kanban_handoff"](handoff_args))

        with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            attempts_after_replay = bs.activity_store.list_attempts(hid)

        # Keep stale-card quiet window < 900s, then scan at 899s (early/cooldown), 900s (due), and immediate duplicate.
        clock.advance(650)  # BASE_TS + 800
        with self._enter_profile("assignee"):
            prog_res = json.loads(
                assignee_tools["kanban_progress"](
                    {"board": board, "task_id": task_id, "run_id": 1, "evidence": "init-alive-800"}
                )
            )
        self.assertTrue(prog_res["ok"], prog_res)

        clock.advance(199)  # BASE_TS + 999 (899s < 900s since t_create)
        with self._enter_profile("recipient"):
            r_early = reg_recip.driver._engine.run_boards()
        with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            attempts_after_early = bs.activity_store.list_attempts(hid)
        recip_reqs_early = list(stub.requests_for_profile("recipient"))

        clock.advance(1)  # BASE_TS + 1000 (900s == REMINDER_COOLDOWN_SECONDS)
        t_due = clock.now()
        with self._enter_profile("recipient"):
            r_due = reg_recip.driver._engine.run_boards()
        with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            attempts_after_due = bs.activity_store.list_attempts(hid)
        recip_reqs_due = list(stub.requests_for_profile("recipient"))

        with self._enter_profile("recipient"):
            r_dup = reg_recip.driver._engine.run_boards()
        with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            attempts_after_dup = bs.activity_store.list_attempts(hid)

        # Gather ALL observations before discriminating assertions.
        h1_early = r_early["boards"][board]["h1_scan"]
        h1_due = r_due["boards"][board]["h1_scan"]
        h1_dup = r_dup["boards"][board]["h1_scan"]
        recip_reqs_final = stub.requests_for_profile("recipient")
        orch_reqs = stub.requests_for_profile("orch")
        assignee_reqs = stub.requests_for_profile("assignee")

        obs = (
            f"hoff_notif={hoff_res['notification']!r} "
            f"replay_res={replay_res!r} "
            f"attempts_initial={attempts_initial!r} "
            f"attempts_after_replay={attempts_after_replay!r} "
            f"h1_early_dec={h1_early['decisions'].get(hid)!r} "
            f"h1_due_dec={h1_due['decisions'].get(hid)!r} "
            f"attempts_after_due={attempts_after_due!r} "
            f"h1_dup_dec={h1_dup['decisions'].get(hid)!r} "
            f"attempts_after_dup={attempts_after_dup!r} "
            f"recip_reqs_early={len(recip_reqs_early)} "
            f"recip_reqs_due={len(recip_reqs_due)} "
            f"recip_reqs_final={len(recip_reqs_final)}"
        )

        # Authority & non-discriminating checks.
        self.assertFalse(hoff_res["ack"]["acked"], obs)
        self.assertTrue(hoff_res["persistence"]["persisted"] and not hoff_res["persistence"]["replayed"], obs)

        # Discriminating initial receipt assertions (truthful unavailable/not delivered/failed recorded).
        notif = hoff_res["notification"]
        self.assertTrue(notif["eligible"], obs)
        self.assertTrue(notif["admitted"], obs)
        self.assertIs(type(notif["attempt_id"]), int, obs)
        self.assertGreater(notif["attempt_id"], 0, obs)
        self.assertEqual(notif["attempt_number"], 1, obs)
        self.assertEqual(notif["attempt_kind"], "immediate", obs)
        self.assertEqual(notif["admitted_at"], t_create, obs)
        self.assertEqual(notif["reason"], "immediate_admitted", obs)
        self.assertEqual(notif["route_status"], "unavailable", obs)
        self.assertEqual(notif["delivery_status"], "unavailable", obs)
        self.assertIs(notif["delivered"], False, obs)
        self.assertIs(notif["transient"], False, obs)
        self.assertEqual(notif["attempt_outcome"], "failed", obs)
        self.assertIs(notif["attempt_recorded"], True, obs)
        self.assertIs(notif["attempt_applied"], True, obs)
        self.assertEqual(notif["attempt_recording_status"], "recorded", obs)
        self.assertEqual(notif["attempt_recording_reason"], "recorded", obs)
        self.assertEqual(notif["attempt_detail"], "route_unavailable", obs)

        # Independent committed DB state for immediate #1.
        self.assertEqual(len(attempts_initial), 1, obs)
        att1 = attempts_initial[0]
        self.assertEqual(att1.attempt_id, notif["attempt_id"], obs)
        self.assertEqual(att1.attempt_number, 1, obs)
        self.assertEqual(att1.attempt_kind, "immediate", obs)
        self.assertEqual(att1.status, "failed", obs)
        self.assertEqual(att1.admitted_at, t_create, obs)
        self.assertEqual(att1.resolved_at, t_create, obs)
        self.assertEqual(att1.outcome_detail, "route_unavailable", obs)

        # Replay makes no mutation and returns stable IDs with not_attempted notification.
        self.assertTrue(replay_res["ok"], obs)
        self.assertTrue(replay_res["persistence"]["persisted"] and replay_res["persistence"]["replayed"], obs)
        self.assertEqual(replay_res["persistence"]["handoff_id"], hid, obs)
        self.assertEqual(replay_res["persistence"]["comment_id"], origin_cid, obs)
        self.assertFalse(replay_res["ack"]["acked"], obs)
        self.assertFalse(replay_res["notification"]["admitted"], obs)
        self.assertEqual(replay_res["notification"]["reason"], "idempotent_replay", obs)
        self.assertEqual(replay_res["notification"]["delivery_status"], "not_attempted", obs)
        self.assertIs(replay_res["notification"]["attempt_recorded"], False, obs)
        self.assertIs(replay_res["notification"]["attempt_applied"], False, obs)
        self.assertEqual(replay_res["notification"]["attempt_recording_status"], "not_attempted", obs)
        self.assertEqual(attempts_after_replay, attempts_initial, obs)

        # No earlier send (<900s), exactly one new #2 at due scan (900s), and no duplicate send.
        self.assertEqual(len(attempts_after_early), 1, obs)
        self.assertEqual(h1_early["admitted"], [], obs)
        self.assertEqual(h1_early["decisions"][hid]["reason"], "cooldown", obs)
        self.assertEqual(len(recip_reqs_early), 0, obs)

        self.assertEqual(len(attempts_after_due), 2, obs)
        att2 = attempts_after_due[1]
        self.assertEqual(att2.attempt_number, 2, obs)
        self.assertEqual(att2.attempt_kind, "reminder", obs)
        self.assertEqual(att2.status, "delivered_unacked", obs)
        self.assertEqual(att2.admitted_at, t_due, obs)
        self.assertEqual(len(h1_due["admitted"]), 1, obs)
        self.assertEqual(h1_due["decisions"][hid]["reason"], "reminder_admitted", obs)
        self.assertEqual(h1_due["admitted"][0]["delivery_status"], "delivered_unacked", obs)
        self.assertTrue(h1_due["admitted"][0]["live_receipt"], obs)
        self.assertEqual(len(recip_reqs_due), 1, obs)

        self.assertEqual(attempts_after_dup, attempts_after_due, obs)
        self.assertEqual(h1_dup["admitted"], [], obs)
        self.assertEqual(h1_dup["decisions"][hid]["reason"], "cooldown", obs)
        self.assertEqual(len(recip_reqs_final), 1, obs)
        self.assertEqual(len(gw.dispatched_events), 1, obs)
        self.assertEqual(orch_reqs, [], obs)
        self.assertEqual(assignee_reqs, [], obs)

    def test_s7_p5_registered_late_settlement_already_resolved_and_ack_suppresses_due(self) -> None:
        """Obsolete settlement boundary: late manual settlement on terminal registered #1 returns already_resolved/not applied with failed unchanged, and registered kanban_ack suppresses due scan."""
        pkg = _load_package()
        ho = _import_mod("handoff")
        hs = _import_mod("host_store")
        drv_mod = _import_mod("host_driver")

        board = "board-rhnd-settle"
        tenant = "t-rhnd-settle"
        task_id = "t_57000005"
        served = self._setup_standard_profiles(
            board=board,
            tenant=tenant,
            base_orch="orch",
        )
        self._create_board(board)
        self._insert_running_card(
            board, task_id=task_id, assignee="assignee", tenant=tenant, run_id=1, started_at=BASE_TS
        )

        stub = _LoopbackOpenAIStub()
        self.addCleanup(stub.close)
        gw = _RealHostGatewayHarness(hermes_home=self._hermes_home, served_profiles=served, stub=stub)
        self.addCleanup(gw.close)
        gw.publish()

        t_create = BASE_TS + 100
        clock = ho.SyntheticClock(t_create)
        orig_wire = drv_mod.wire_host_driver

        ctx_assignee, _ = self._make_real_ctx("assignee")
        assignee_tools: dict[str, object] = {}
        assignee_regs: list[object] = []
        with self._enter_profile("assignee"):
            with (
                patch.object(ctx_assignee, "register_tool", side_effect=lambda **kw: assignee_tools.__setitem__(str(kw["name"]), kw["handler"])),
                patch.object(drv_mod, "wire_host_driver", side_effect=lambda c: (assignee_regs.append(orig_wire(c)), assignee_regs[-1])[1]),
            ):
                pkg.register(ctx_assignee)
        reg_assignee = assignee_regs[0]
        self.addCleanup(reg_assignee.unload)
        reg_assignee.driver._engine._clock = clock.now
        reg_assignee.delivery._clock = clock.now

        ctx_recip, _ = self._make_real_ctx("recipient")
        recip_tools: dict[str, object] = {}
        recip_regs: list[object] = []
        with self._enter_profile("recipient"):
            with (
                patch.object(ctx_recip, "register_tool", side_effect=lambda **kw: recip_tools.__setitem__(str(kw["name"]), kw["handler"])),
                patch.object(drv_mod, "wire_host_driver", side_effect=lambda c: (recip_regs.append(orig_wire(c)), recip_regs[-1])[1]),
            ):
                pkg.register(ctx_recip)
        reg_recip = recip_regs[0]
        self.addCleanup(reg_recip.unload)
        reg_recip.driver._engine._clock = clock.now
        reg_recip.delivery._clock = clock.now

        with self._enter_profile("assignee"):
            hoff_res = json.loads(
                assignee_tools["kanban_handoff"](
                    {
                        "board": board,
                        "task_id": task_id,
                        "run_id": 1,
                        "request_id": "req-rhnd-settle-1",
                        "recipient": "recipient",
                        "report": "decision",
                        "summary": "registered handoff late settlement boundary check",
                        "completed": "c",
                        "remaining": "r",
                        "next_action": "ack",
                    }
                )
            )
        self.assertTrue(hoff_res["ok"], hoff_res)
        hid = hoff_res["persistence"]["handoff_id"]
        att1_id = hoff_res["notification"]["attempt_id"]
        self.assertIsNotNone(att1_id)

        with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            attempts_before_settle = bs.activity_store.list_attempts(hid)
            svc = ho.OfflineHandoffService(bs.activity_store, clock)
            scan_ctx = ho.PrincipalContext(
                principal_id="assignee",
                scope=ho.Scope(board, tenant, task_id, 1),
            )
            clock.advance(20)
            late_rec = svc.record_attempt_result(
                scan_ctx,
                handoff_id=hid,
                attempt_id=att1_id,
                outcome="delivered_unacked",
                detail="late_settlement_attempt",
            )
            attempts_after_settle = bs.activity_store.list_attempts(hid)

        clock.advance(30)
        with self._enter_profile("recipient"):
            ack_res = json.loads(
                recip_tools["kanban_ack"](
                    {
                        "board": board,
                        "task_id": task_id,
                        "run_id": 1,
                        "handoff_id": hid,
                    }
                )
            )

        clock.advance(950)  # >= 900s past creation
        with self._enter_profile("recipient"):
            r_recip = reg_recip.driver._engine.run_boards()

        with hs.open_board_store(board, open_ledger=False, open_activity=True, open_receiver=False) as bs:
            assert bs.activity_store is not None
            attempts_after_scan = bs.activity_store.list_attempts(hid)

        h1_scan = r_recip["boards"][board]["h1_scan"]
        obs = (
            f"hoff_notif={hoff_res['notification']!r} "
            f"attempts_before_settle={attempts_before_settle!r} "
            f"late_rec={late_rec!r} "
            f"attempts_after_settle={attempts_after_settle!r} "
            f"ack_res={ack_res!r} "
            f"h1_scan={h1_scan!r} "
            f"attempts_after_scan={attempts_after_scan!r}"
        )

        # Discriminating late-settlement assertions (obsolete settlement boundary).
        self.assertIs(late_rec.applied, False, obs)
        self.assertIs(late_rec.stale, True, obs)
        self.assertEqual(late_rec.reason, "already_resolved", obs)
        self.assertEqual(late_rec.status, "failed", obs)
        self.assertIs(late_rec.reopened, False, obs)
        self.assertEqual(len(attempts_after_settle), 1, obs)
        self.assertEqual(attempts_after_settle, attempts_before_settle, obs)
        self.assertEqual(attempts_after_settle[0].status, "failed", obs)
        self.assertEqual(attempts_after_settle[0].admitted_at, t_create, obs)
        self.assertEqual(attempts_after_settle[0].resolved_at, t_create, obs)
        self.assertEqual(attempts_after_settle[0].outcome_detail, "route_unavailable", obs)

        # Registered ACK suppresses due scan with 0 new attempts and 0 dispatches.
        self.assertTrue(ack_res["ok"] and ack_res["ack"]["acked"], obs)
        self.assertTrue(h1_scan["ok"] and h1_scan["scanned"], obs)
        self.assertEqual(len(attempts_after_scan), 1, obs)
        self.assertEqual(h1_scan["admitted"], [], obs)
        self.assertEqual(h1_scan["decisions"][hid]["reason"], "acked", obs)
        self.assertEqual(stub.requests_for_profile("recipient"), [], obs)
        self.assertEqual(gw.dispatched_events, [], obs)

    def test_w7_below_cap_attempt2_accepted_crash_recovery_no_ack_and_ack_race_and_recipient_validation(
        self,
    ) -> None:
        """W7 host verification: (a) real registered reminder #1 (attempt #2, below cap) accepted receipt crash before settlement with no ACK counts once, never resends #2, and permits distinct #3 at due time; (b) ACK-before-recovery race reconciles #2 to delivered_unacked, retains ACK, and stays silent; (c) invalid/reserved recipients rejected with unchanged activity.db while valid unlisted recipients succeed."""
        pkg = _load_package()
        ho = _import_mod("handoff")
        hs = _import_mod("host_store")
        drv_mod = _import_mod("host_driver")
        orig_wire = drv_mod.wire_host_driver

        # (a) Below-cap attempt #2 accepted live receipt -> crash before settlement -> no ACK -> recovery reconciles #2, no resend, distinct #3 at due time.
        for scenario in ("no_ack_below_cap", "ack_before_recovery_race"):
            with self.subTest(host_below_cap=scenario):
                _clear_host_caches()
                board = f"board-w7-{'na' if scenario == 'no_ack_below_cap' else 'ar'}"
                tenant = f"t-w7-{'na' if scenario == 'no_ack_below_cap' else 'ar'}"
                task_id = "t_77000101" if scenario == "no_ack_below_cap" else "t_77000102"
                served = self._setup_standard_profiles(
                    board=board,
                    tenant=tenant,
                    base_orch="orch",
                )
                self._create_board(board)
                self._insert_running_card(
                    board,
                    task_id=task_id,
                    assignee="assignee",
                    tenant=tenant,
                    run_id=1,
                    started_at=BASE_TS,
                )

                stub = _LoopbackOpenAIStub()
                gw = _RealHostGatewayHarness(
                    hermes_home=self._hermes_home,
                    served_profiles=served,
                    stub=stub,
                )
                gw.publish()
                reg_assignee = None
                reg_recip1 = None
                reg_recip2 = None
                try:
                    t_create = BASE_TS + 100
                    clock = ho.SyntheticClock(t_create)

                    ctx_assignee, _ = self._make_real_ctx("assignee")
                    assignee_tools: dict[str, object] = {}
                    a_regs: list[object] = []
                    with self._enter_profile("assignee"):
                        with (
                            patch.object(
                                ctx_assignee,
                                "register_tool",
                                side_effect=lambda **kw: assignee_tools.__setitem__(
                                    str(kw["name"]), kw["handler"]
                                ),
                            ),
                            patch.object(
                                drv_mod,
                                "wire_host_driver",
                                side_effect=lambda c: (a_regs.append(orig_wire(c)), a_regs[-1])[1],
                            ),
                        ):
                            pkg.register(ctx_assignee)
                    reg_assignee = a_regs[0]
                    reg_assignee.driver._engine._clock = clock.now
                    reg_assignee.delivery._clock = clock.now

                    ctx_recip1, _ = self._make_real_ctx("recipient")
                    recip_tools1: dict[str, object] = {}
                    r_regs1: list[object] = []
                    with self._enter_profile("recipient"):
                        with (
                            patch.object(
                                ctx_recip1,
                                "register_tool",
                                side_effect=lambda **kw: recip_tools1.__setitem__(
                                    str(kw["name"]), kw["handler"]
                                ),
                            ),
                            patch.object(
                                drv_mod,
                                "wire_host_driver",
                                side_effect=lambda c: (r_regs1.append(orig_wire(c)), r_regs1[-1])[1],
                            ),
                        ):
                            pkg.register(ctx_recip1)
                    reg_recip1 = r_regs1[0]
                    reg_recip1.driver._engine._clock = clock.now
                    reg_recip1.delivery._clock = clock.now

                    with self._enter_profile("assignee"):
                        hoff_res = json.loads(
                            assignee_tools["kanban_handoff"](
                                {
                                    "board": board,
                                    "task_id": task_id,
                                    "run_id": 1,
                                    "request_id": f"req-w7-host-{scenario}",
                                    "recipient": "recipient",
                                    "report": "decision",
                                    "summary": f"host below-cap crash {scenario}",
                                    "completed": "step 1",
                                    "remaining": "step 2",
                                    "next_action": "ack",
                                }
                            )
                        )
                    self.assertTrue(hoff_res["ok"], hoff_res)
                    hid = str(hoff_res["persistence"]["handoff_id"])
                    att1_id = hoff_res["notification"]["attempt_id"]
                    self.assertIsInstance(att1_id, int)

                    # Keep stale-card quiet window < 900s, then advance to exact 900s due time for attempt #2.
                    clock.advance(700)
                    with self._enter_profile("assignee"):
                        prog_res = json.loads(
                            assignee_tools["kanban_progress"](
                                {
                                    "board": board,
                                    "task_id": task_id,
                                    "run_id": 1,
                                    "evidence": f"alive-700-{scenario}",
                                }
                            )
                        )
                    self.assertTrue(prog_res["ok"], prog_res)
                    clock.advance(200)  # +900s since t_create

                    # Deliver attempt #2 with real local receipt, then crash BEFORE record_attempt_result settles sender_retry_attempts.
                    with (
                        self._enter_profile("recipient"),
                        patch.object(
                            ho.OfflineHandoffService,
                            "record_attempt_result",
                            side_effect=RuntimeError("simulated host crash before settlement"),
                        ),
                    ):
                        reg_recip1.driver._engine.run_boards()

                    with hs.open_board_store(
                        board, open_ledger=False, open_activity=True, open_receiver=False
                    ) as bs:
                        assert bs.activity_store is not None
                        atts_crashed = bs.activity_store.list_attempts(hid)

                    self.assertEqual(len(stub.requests_for_profile("recipient")), 1)
                    self.assertEqual(len(atts_crashed), 2)
                    att2_id = atts_crashed[1].attempt_id
                    self.assertEqual(atts_crashed[0].attempt_id, att1_id)
                    self.assertEqual([a.status for a in atts_crashed], ["failed", "in_flight"])

                    # Unload first recipient instance (simulate process restart).
                    reg_recip1.unload()
                    reg_recip1 = None

                    # Register fresh recipient instance after restart.
                    ctx_recip2, _ = self._make_real_ctx("recipient")
                    recip_tools2: dict[str, object] = {}
                    r_regs2: list[object] = []
                    with self._enter_profile("recipient"):
                        with (
                            patch.object(
                                ctx_recip2,
                                "register_tool",
                                side_effect=lambda **kw: recip_tools2.__setitem__(
                                    str(kw["name"]), kw["handler"]
                                ),
                            ),
                            patch.object(
                                drv_mod,
                                "wire_host_driver",
                                side_effect=lambda c: (r_regs2.append(orig_wire(c)), r_regs2[-1])[1],
                            ),
                        ):
                            pkg.register(ctx_recip2)
                    reg_recip2 = r_regs2[0]
                    reg_recip2.driver._engine._clock = clock.now
                    reg_recip2.delivery._clock = clock.now

                    if scenario == "ack_before_recovery_race":
                        clock.advance(50)
                        with self._enter_profile("recipient"):
                            ack_res = json.loads(
                                recip_tools2["kanban_ack"](
                                    {
                                        "board": board,
                                        "task_id": task_id,
                                        "run_id": 1,
                                        "handoff_id": hid,
                                    }
                                )
                            )
                        self.assertTrue(ack_res["ok"] and ack_res["ack"]["acked"], ack_res)

                        clock.advance(ho.REMINDER_COOLDOWN_SECONDS)
                        with self._enter_profile("recipient"):
                            r_rec = reg_recip2.driver._engine.run_boards()

                        with hs.open_board_store(
                            board, open_ledger=False, open_activity=True, open_receiver=False
                        ) as bs:
                            assert bs.activity_store is not None
                            atts_after = bs.activity_store.list_attempts(hid)

                        h1_scan = r_rec["boards"][board]["h1_scan"]
                        self.assertTrue(h1_scan["ok"] and h1_scan["scanned"], h1_scan)
                        self.assertEqual(h1_scan["admitted"], [])
                        self.assertEqual(h1_scan["decisions"][hid]["reason"], "acked")
                        self.assertEqual(len(atts_after), 2)
                        self.assertEqual([a.attempt_id for a in atts_after], [att1_id, att2_id])
                        self.assertEqual(
                            [a.status for a in atts_after],
                            ["failed", "delivered_unacked"],
                        )
                        self.assertEqual(len(stub.requests_for_profile("recipient")), 1)
                    else:
                        # No ACK: at +899s after attempt #2, recovery reconciles #2 to delivered_unacked, cooldown blocks resend.
                        clock.advance(ho.REMINDER_COOLDOWN_SECONDS - 1)
                        with self._enter_profile("recipient"):
                            r_899 = reg_recip2.driver._engine.run_boards()

                        with hs.open_board_store(
                            board, open_ledger=False, open_activity=True, open_receiver=False
                        ) as bs:
                            assert bs.activity_store is not None
                            atts_899 = bs.activity_store.list_attempts(hid)

                        h1_899 = r_899["boards"][board]["h1_scan"]
                        self.assertTrue(h1_899["ok"] and h1_899["scanned"], h1_899)
                        self.assertEqual(h1_899["admitted"], [])
                        self.assertEqual(h1_899["decisions"][hid]["reason"], "cooldown")
                        self.assertEqual(len(atts_899), 2)
                        self.assertEqual([a.attempt_id for a in atts_899], [att1_id, att2_id])
                        self.assertEqual(
                            [a.status for a in atts_899],
                            ["failed", "delivered_unacked"],
                        )
                        self.assertEqual(len(stub.requests_for_profile("recipient")), 1)

                        # At exact +900s (due time without ACK): distinct reminder #2 (attempt #3) IS delivered once.
                        clock.advance(1)
                        with self._enter_profile("recipient"):
                            r_900 = reg_recip2.driver._engine.run_boards()

                        with hs.open_board_store(
                            board, open_ledger=False, open_activity=True, open_receiver=False
                        ) as bs:
                            assert bs.activity_store is not None
                            atts_900 = bs.activity_store.list_attempts(hid)

                        h1_900 = r_900["boards"][board]["h1_scan"]
                        self.assertTrue(h1_900["ok"] and h1_900["scanned"], h1_900)
                        self.assertEqual(len(h1_900["admitted"]), 1)
                        self.assertEqual(h1_900["decisions"][hid]["reason"], "reminder_admitted")
                        self.assertEqual(len(atts_900), 3)
                        self.assertNotEqual(atts_900[2].attempt_id, att2_id)
                        self.assertEqual(
                            [a.status for a in atts_900],
                            ["failed", "delivered_unacked", "delivered_unacked"],
                        )
                        self.assertEqual(len(stub.requests_for_profile("recipient")), 2)
                finally:
                    if reg_recip2 is not None:
                        reg_recip2.unload()
                    if reg_recip1 is not None:
                        reg_recip1.unload()
                    if reg_assignee is not None:
                        reg_assignee.unload()
                    gw.close()
                    stub.close()

        # (c) Host registered kanban_handoff named recipient syntax/reserved validation vs valid unlisted.
        with self.subTest(host_recipient_validation=True):
            _clear_host_caches()
            board = "board-w7-rv"
            tenant = "t-w7-rv"
            task_id = "t_77000103"
            served = self._setup_standard_profiles(
                board=board,
                tenant=tenant,
                base_orch="orch",
            )
            board_dir = self._create_board(board)
            self._insert_running_card(
                board,
                task_id=task_id,
                assignee="assignee",
                tenant=tenant,
                run_id=1,
                started_at=BASE_TS,
            )
            stub = _LoopbackOpenAIStub()
            gw = _RealHostGatewayHarness(
                hermes_home=self._hermes_home,
                served_profiles=served,
                stub=stub,
            )
            gw.publish()
            reg_assignee = None
            try:
                clock = ho.SyntheticClock(BASE_TS + 100)
                ctx_assignee, _ = self._make_real_ctx("assignee")
                assignee_tools: dict[str, object] = {}
                a_regs: list[object] = []
                with self._enter_profile("assignee"):
                    with (
                        patch.object(
                            ctx_assignee,
                            "register_tool",
                            side_effect=lambda **kw: assignee_tools.__setitem__(
                                str(kw["name"]), kw["handler"]
                            ),
                        ),
                        patch.object(
                            drv_mod,
                            "wire_host_driver",
                            side_effect=lambda c: (a_regs.append(orig_wire(c)), a_regs[-1])[1],
                        ),
                    ):
                        pkg.register(ctx_assignee)
                reg_assignee = a_regs[0]
                reg_assignee.driver._engine._clock = clock.now
                reg_assignee.delivery._clock = clock.now

                for idx, bad_recip in enumerate(
                    ("custom", "Custom", "self", "persona-bot", "Recip-Upper", "foo/bar", "a:b", "a" * 65)
                ):
                    with self._enter_profile("assignee"):
                        res_bad = json.loads(
                            assignee_tools["kanban_handoff"](
                                {
                                    "board": board,
                                    "task_id": task_id,
                                    "run_id": 1,
                                    "request_id": f"req-w7-hrv-bad-{idx}",
                                    "recipient": bad_recip,
                                    "report": "decision",
                                    "summary": "bad host recipient",
                                    "completed": "a",
                                    "remaining": "b",
                                    "next_action": "ack",
                                }
                            )
                        )
                    self.assertIs(res_bad["ok"], False, (bad_recip, res_bad))
                    self.assertEqual(res_bad["code"], "validation_error", (bad_recip, res_bad))

                # Invalid/reserved host recipients must leave activity.db completely unchanged (not even created).
                act_db_path = board_dir / "hermes-kanban-manual" / "activity.db"
                self.assertFalse(
                    act_db_path.exists(),
                    f"Rejected invalid/reserved recipients must not create or mutate {act_db_path}",
                )

                # Valid unlisted named recipient and 'default' succeed without allowlist.
                for valid_recip in ("unlisted_peer", "default"):
                    with self._enter_profile("assignee"):
                        res_ok = json.loads(
                            assignee_tools["kanban_handoff"](
                                {
                                    "board": board,
                                    "task_id": task_id,
                                    "run_id": 1,
                                    "request_id": f"req-w7-hrv-ok-{valid_recip}",
                                    "recipient": valid_recip,
                                    "report": "decision",
                                    "summary": f"valid unlisted {valid_recip}",
                                    "completed": "a",
                                    "remaining": "b",
                                    "next_action": "ack",
                                }
                            )
                        )
                    self.assertIs(res_ok["ok"], True, (valid_recip, res_ok))
            finally:
                if reg_assignee is not None:
                    reg_assignee.unload()
                gw.close()
                stub.close()

    def test_cr248_stopped_unheld_h1_no_reopen_or_init_lock_and_controls(self) -> None:
        """CR248/5069936621: stopped instance after actual unheld H1 reservation must not reopen activity store, take init.lock, or inject; retains instance_stopped event and proven non-send via existing scan store; normal and ambiguous unheld crash/dedup controls persist and prevent duplicate sends without real delivery."""
        import fcntl
        from gateway import session_context
        from hermes_cli import plugins as hplugins

        ho = _import_mod("handoff")
        hs = _import_mod("host_store")

        class _SimulatedCrashAfterDeliver(BaseException):
            pass

        def _resolve_fd_path(fd_arg: object) -> str:
            name = getattr(fd_arg, "name", None)
            if isinstance(name, (str, bytes)):
                return os.fsdecode(name)
            try:
                fileno = fd_arg if isinstance(fd_arg, int) else fd_arg.fileno()
                return os.readlink(f"/proc/self/fd/{fileno}")
            except Exception:
                return ""

        def _read_producer_rows(board_dir: Path, hid: str) -> list[tuple[object, ...]]:
            act_path = board_dir / "hermes-kanban-manual" / "activity.db"
            conn = sqlite3.connect(str(act_path))
            try:
                rows = conn.execute(
                    """
                    SELECT attempt_id, attempt_number, outcome, proven_non_send, outcome_detail
                    FROM sender_attempt_outcomes
                    WHERE handoff_id = ?
                    ORDER BY attempt_number ASC, attempt_id ASC
                    """,
                    (hid,),
                ).fetchall()
                return [tuple(r) for r in rows]
            finally:
                conn.close()

        def _seed_due_unheld_h1(
            board: str,
            tenant: str,
            task_id: str,
            req_id: str,
        ) -> tuple[Path, object, str, int]:
            self._setup_standard_profiles(board=board, tenant=tenant, base_orch="orch")
            bdir = self._create_board(board)
            self._insert_running_card(
                board,
                task_id=task_id,
                assignee="assignee",
                tenant=tenant,
                run_id=1,
                started_at=BASE_TS,
            )
            clock = ho.SyntheticClock(BASE_TS + 100)
            with hs.open_board_store(
                board, open_ledger=False, open_activity=True, open_receiver=False
            ) as bs:
                assert bs.activity_store is not None
                bs.activity_store.sync_task_state(
                    board,
                    tenant,
                    task_id,
                    1,
                    "assignee",
                    "running",
                    "manual:assignee",
                    None,
                )
                svc = ho.OfflineHandoffService(bs.activity_store, clock)
                send_ctx = ho.PrincipalContext(
                    principal_id="assignee",
                    scope=ho.Scope(board, tenant, task_id, 1),
                )
                h_res = svc.create_handoff(
                    send_ctx,
                    ho.HandoffPayload(
                        request_id=req_id,
                        recipient_id="recipient",
                        report_kind="decision",
                        summary=f"cr248 {req_id}",
                        completed="step 1",
                        remaining="step 2",
                        next_action="ack",
                    ),
                )
                assert h_res.notification.attempt_id is not None
                att1_id = h_res.notification.attempt_id
                svc.record_attempt_result(
                    send_ctx,
                    handoff_id=h_res.handoff_id,
                    attempt_id=att1_id,
                    outcome="delivered_unacked",
                    detail="init",
                )
            clock.advance(950)  # >= 900s cooldown so reminder attempt #2 is due
            return bdir, clock, h_res.handoff_id, att1_id

        # (1) Stopped instance after actual unheld H1 reservation:
        #     0 reopen / 0 init.lock / 0 inject during stopped deliver(), while retaining
        #     instance_stopped delivery event and attempt-bound proven non-send via scan store.
        with self.subTest(case="stopped_unheld_h1_no_reopen_no_init_lock"):
            _clear_host_caches()
            board = "board-cr248-stop"
            tenant = "t-cr248-stop"
            task_id = "t_24800001"
            bdir, clock, hid, att1_id = _seed_due_unheld_h1(
                board, tenant, task_id, "req-cr248-stop"
            )

            marker = object()
            hplugins.publish_gateway_message_host(marker, lambda **kw: False)
            try:
                stopped_flag = {"stopped": False}
                in_deliver = {"active": False}
                pre_deliver_open_calls = 0
                in_deliver_open_calls = 0
                delivery_open_calls = 0
                pre_deliver_init_lock_flocks = 0
                in_deliver_init_lock_flocks = 0
                in_deliver_all_flocks = 0
                inject_calls = 0

                orig_hs_open = hs.open_board_store
                orig_flock = fcntl.flock

                def _spy_hs_open(*args, **kwargs):
                    nonlocal pre_deliver_open_calls, in_deliver_open_calls
                    if in_deliver["active"]:
                        in_deliver_open_calls += 1
                    else:
                        pre_deliver_open_calls += 1
                    return orig_hs_open(*args, **kwargs)

                def _spy_flock(fd, op):
                    nonlocal pre_deliver_init_lock_flocks, in_deliver_init_lock_flocks, in_deliver_all_flocks
                    path = _resolve_fd_path(fd)
                    is_init_lock = path.endswith("init.lock")
                    if in_deliver["active"]:
                        in_deliver_all_flocks += 1
                        if is_init_lock:
                            in_deliver_init_lock_flocks += 1
                    elif is_init_lock:
                        pre_deliver_init_lock_flocks += 1
                    return orig_flock(fd, op)

                def _spy_inject(*args, **kwargs):
                    nonlocal inject_calls
                    inject_calls += 1
                    return False

                with (
                    patch.object(hs, "open_board_store", side_effect=_spy_hs_open),
                    patch.object(fcntl, "flock", side_effect=_spy_flock),
                ):
                    ctx_recip, _, _, deliv_recip, eng_recip = self._build_instance(
                        "recipient",
                        clock=clock.now,
                        stop_predicate=lambda: stopped_flag["stopped"],
                    )
                    eng_recip._open_board_store = _spy_hs_open

                    def _spy_delivery_open(*args, **kwargs):
                        nonlocal delivery_open_calls
                        delivery_open_calls += 1
                        return _spy_hs_open(*args, **kwargs)

                    deliv_recip._open_board_store = _spy_delivery_open
                    orig_deliver = deliv_recip.deliver
                    captured_reqs: list[object] = []
                    captured_outs: list[object] = []

                    def _stop_then_deliver(req):
                        captured_reqs.append(req)
                        # Confirm board is genuinely unheld (no held activity store) at delivery time.
                        self.assertNotIn(board, eng_recip.held_boards)
                        self.assertIsNone(deliv_recip._held_activity_accessor(board))
                        eng_recip.stop()
                        stopped_flag["stopped"] = True
                        in_deliver["active"] = True
                        try:
                            out = orig_deliver(req)
                        finally:
                            in_deliver["active"] = False
                        captured_outs.append(out)
                        return out

                    eng_recip._delivery_sink = _stop_then_deliver
                    with (
                        patch.object(ctx_recip, "inject_message", side_effect=_spy_inject),
                        self._enter_profile("recipient"),
                    ):
                        r_stop = eng_recip.run_boards()

                # Confirm spies actively observed the real unheld scan open/init.lock before deliver().
                self.assertGreaterEqual(pre_deliver_open_calls, 1)
                self.assertGreaterEqual(pre_deliver_init_lock_flocks, 1)

                # Discriminating assertions: stopped deliver() must NEVER reopen activity store, take init.lock, or inject.
                self.assertEqual(delivery_open_calls, 0)
                self.assertEqual(in_deliver_open_calls, 0)
                self.assertEqual(in_deliver_init_lock_flocks, 0)
                self.assertEqual(in_deliver_all_flocks, 0)
                self.assertEqual(inject_calls, 0)

                # Allocated attempt #2 and instance_stopped delivery outcome/event preserved.
                self.assertEqual(len(captured_reqs), 1)
                req2 = captured_reqs[0]
                self.assertEqual(req2.kind, "h1_reminder")
                self.assertEqual(req2.handoff_id, hid)
                self.assertIs(type(req2.attempt_id), int)
                self.assertGreater(req2.attempt_id, 0)
                self.assertEqual(req2.attempt_number, 2)

                self.assertEqual(len(captured_outs), 1)
                out2 = captured_outs[0]
                self.assertEqual(out2.status, "route_unavailable")
                self.assertIs(out2.proven_non_send, True)
                self.assertEqual(out2.reason, "instance_stopped")
                self.assertIs(out2.live_receipt, False)

                deliv_events = deliv_recip.drain_board_deliveries(board)
                self.assertEqual(len(deliv_events), 1)
                self.assertEqual(deliv_events[0]["kind"], "h1_reminder")
                self.assertEqual(deliv_events[0]["handoff_id"], hid)
                self.assertEqual(deliv_events[0]["attempt_number"], 2)
                self.assertEqual(deliv_events[0]["status"], "route_unavailable")
                self.assertEqual(deliv_events[0]["reason"], "instance_stopped")
                self.assertEqual(deliv_events[0]["target"], "recipient")

                adm = r_stop["boards"][board]["h1_scan"]["admitted"][0]
                self.assertEqual(adm["attempt_id"], req2.attempt_id)
                self.assertEqual(adm["attempt_number"], 2)
                self.assertEqual(adm["delivery_status"], "route_unavailable")
                self.assertEqual(adm["attempt_outcome"], "failed")
                self.assertEqual(adm["attempt_detail"], "instance_stopped")

                # Fresh reopen confirms attempt-bound proven non-send proof (via watchdog scan store) AND settlement.
                producer_rows = _read_producer_rows(bdir, hid)
                self.assertEqual(
                    producer_rows,
                    [
                        (att1_id, 1, "delivered_unacked", 0, "init"),
                        (req2.attempt_id, 2, "failed", 1, "instance_stopped"),
                    ],
                )
                with hs.open_board_store(
                    board, open_ledger=False, open_activity=True, open_receiver=False
                ) as bs_fresh:
                    assert bs_fresh.activity_store is not None
                    atts_fresh = bs_fresh.activity_store.list_attempts(hid)
                self.assertEqual(len(atts_fresh), 2)
                self.assertEqual([a.attempt_number for a in atts_fresh], [1, 2])
                self.assertEqual(atts_fresh[1].attempt_id, req2.attempt_id)
                self.assertEqual(atts_fresh[1].status, "failed")
                self.assertEqual(atts_fresh[1].outcome_detail, "instance_stopped")
                self.assertIsNotNone(atts_fresh[1].resolved_at)
            finally:
                hplugins.clear_published_gateway_message_host(marker)

        # (2) Normal accepted unheld H1 control + crash before watchdog settlement ->
        #     HostDelivery._persist_h1_producer_outcome persists delivered_unacked;
        #     fresh reopen reconciles without duplicate send (no real delivery).
        with self.subTest(case="normal_unheld_h1_crash_dedup_control"):
            _clear_host_caches()
            board = "board-cr248-norm"
            tenant = "t-cr248-norm"
            task_id = "t_24800002"
            bdir, clock, hid, att1_id = _seed_due_unheld_h1(
                board, tenant, task_id, "req-cr248-norm"
            )

            marker = object()
            hplugins.publish_gateway_message_host(marker, lambda **kw: False)
            try:
                ctx_r1, _, _, deliv_r1, eng_r1 = self._build_instance(
                    "recipient", clock=clock.now
                )
                inject_calls_1 = 0

                def _synthetic_accept_inject(content: str, role: str = "user", *, session_key=None, origin=None) -> bool:
                    nonlocal inject_calls_1
                    del role, session_key, origin
                    inject_calls_1 += 1
                    toks = session_context.set_session_vars(
                        platform="slack",
                        chat_id="C-SYN-RECIPIENT",
                        session_id="sess-cr248-norm",
                        profile="recipient",
                    )
                    try:
                        pre_res = deliv_r1.on_pre_llm_call(
                            session_id="sess-cr248-norm",
                            turn_id="turn-norm-1",
                            user_message=content,
                            platform="slack",
                        )
                        self.assertIsInstance(pre_res, dict, pre_res)
                        assert isinstance(pre_res, dict)
                        m = re.search(r"KMW-RECEIPT/2 ([0-9a-f]{64})", str(pre_res.get("context", "")))
                        self.assertIsNotNone(m, pre_res)
                        assert m is not None
                        deliv_r1.on_post_llm_call(
                            session_id="sess-cr248-norm",
                            turn_id="turn-norm-1",
                            assistant_response=f"KMW-RECEIPT/2 {m.group(1)}",
                        )
                    finally:
                        session_context.clear_session_vars(toks)
                    return True

                orig_deliver_1 = deliv_r1.deliver
                captured_req_norm: list[object] = []

                def _deliver_then_crash(req):
                    captured_req_norm.append(req)
                    self.assertIsNone(deliv_r1._held_activity_accessor(board))
                    out = orig_deliver_1(req)
                    self.assertEqual(out.status, "accepted", out)
                    self.assertTrue(out.live_receipt, out)
                    raise _SimulatedCrashAfterDeliver("crash before watchdog settlement")

                eng_r1._delivery_sink = _deliver_then_crash
                with (
                    patch.object(ctx_r1, "inject_message", side_effect=_synthetic_accept_inject),
                    self._enter_profile("recipient"),
                    self.assertRaises(_SimulatedCrashAfterDeliver),
                ):
                    eng_r1.run_boards()

                self.assertEqual(inject_calls_1, 1)
                self.assertEqual(len(captured_req_norm), 1)
                att2_id = captured_req_norm[0].attempt_id

                # Fresh reopen before recovery: attempt #2 is still in_flight, but producer proof is already durable!
                self.assertEqual(
                    _read_producer_rows(bdir, hid),
                    [
                        (att1_id, 1, "delivered_unacked", 0, "init"),
                        (att2_id, 2, "delivered_unacked", 0, "ok"),
                    ],
                )
                with hs.open_board_store(
                    board, open_ledger=False, open_activity=True, open_receiver=False
                ) as bs_mid:
                    assert bs_mid.activity_store is not None
                    self.assertEqual(
                        [a.status for a in bs_mid.activity_store.list_attempts(hid)],
                        ["delivered_unacked", "in_flight"],
                    )

                eng_r1.shutdown()

                # Fresh instance after restart within cooldown reconciles #2 -> delivered_unacked with ZERO duplicate send.
                clock.advance(ho.REMINDER_COOLDOWN_SECONDS - 1)
                ctx_r2, _, _, _, eng_r2 = self._build_instance("recipient", clock=clock.now)
                inject_calls_2 = 0

                def _spy_no_dup(*args, **kwargs):
                    nonlocal inject_calls_2
                    inject_calls_2 += 1
                    return False

                with (
                    patch.object(ctx_r2, "inject_message", side_effect=_spy_no_dup),
                    self._enter_profile("recipient"),
                ):
                    r_rec = eng_r2.run_boards()

                h1_rec = r_rec["boards"][board]["h1_scan"]
                self.assertTrue(h1_rec["ok"] and h1_rec["scanned"], h1_rec)
                self.assertEqual(h1_rec["admitted"], [])
                self.assertEqual(h1_rec["decisions"][hid]["reason"], "cooldown")
                self.assertEqual(inject_calls_2, 0)
                with hs.open_board_store(
                    board, open_ledger=False, open_activity=True, open_receiver=False
                ) as bs_after:
                    assert bs_after.activity_store is not None
                    atts_after = bs_after.activity_store.list_attempts(hid)
                self.assertEqual(len(atts_after), 2)
                self.assertEqual([a.attempt_id for a in atts_after][1], att2_id)
                self.assertEqual(
                    [a.status for a in atts_after],
                    ["delivered_unacked", "delivered_unacked"],
                )
            finally:
                hplugins.clear_published_gateway_message_host(marker)

        # (3) Ambiguous unheld H1 control (inject raises -> unknown) + crash before watchdog settlement ->
        #     HostDelivery._persist_h1_producer_outcome persists unknown;
        #     fresh reopen past cooldown fences as unresolved_unknown with ZERO duplicate sends.
        with self.subTest(case="ambiguous_unheld_h1_crash_dedup_control"):
            _clear_host_caches()
            board = "board-cr248-ambig"
            tenant = "t-cr248-ambig"
            task_id = "t_24800003"
            bdir, clock, hid, att1_id = _seed_due_unheld_h1(
                board, tenant, task_id, "req-cr248-ambig"
            )

            marker = object()
            hplugins.publish_gateway_message_host(marker, lambda **kw: False)
            try:
                ctx_a1, _, _, deliv_a1, eng_a1 = self._build_instance(
                    "recipient", clock=clock.now
                )
                inject_calls_a1 = 0

                def _ambiguous_inject(*args, **kwargs):
                    nonlocal inject_calls_a1
                    inject_calls_a1 += 1
                    raise RuntimeError("simulated ambiguous inject error")

                orig_deliver_a1 = deliv_a1.deliver
                captured_req_ambig: list[object] = []

                def _deliver_ambig_then_crash(req):
                    captured_req_ambig.append(req)
                    self.assertIsNone(deliv_a1._held_activity_accessor(board))
                    out = orig_deliver_a1(req)
                    self.assertEqual(out.status, "unknown", out)
                    self.assertIs(out.proven_non_send, False)
                    raise _SimulatedCrashAfterDeliver("crash after ambiguous deliver")

                eng_a1._delivery_sink = _deliver_ambig_then_crash
                with (
                    patch.object(ctx_a1, "inject_message", side_effect=_ambiguous_inject),
                    self._enter_profile("recipient"),
                    self.assertRaises(_SimulatedCrashAfterDeliver),
                ):
                    eng_a1.run_boards()

                self.assertEqual(inject_calls_a1, 1)
                self.assertEqual(len(captured_req_ambig), 1)
                att2_id = captured_req_ambig[0].attempt_id

                self.assertEqual(
                    _read_producer_rows(bdir, hid),
                    [
                        (att1_id, 1, "delivered_unacked", 0, "init"),
                        (att2_id, 2, "unknown", 0, "inject_exception:RuntimeError"),
                    ],
                )
                eng_a1.shutdown()

                # Fresh instance past cooldown reconciles #2 -> unknown and fences with ZERO duplicate sends.
                clock.advance(ho.REMINDER_COOLDOWN_SECONDS + 50)
                ctx_a2, _, _, _, eng_a2 = self._build_instance("recipient", clock=clock.now)
                inject_calls_a2 = 0

                def _spy_no_dup_ambig(*args, **kwargs):
                    nonlocal inject_calls_a2
                    inject_calls_a2 += 1
                    return False

                with (
                    patch.object(ctx_a2, "inject_message", side_effect=_spy_no_dup_ambig),
                    self._enter_profile("recipient"),
                ):
                    r_ambig = eng_a2.run_boards()

                h1_ambig = r_ambig["boards"][board]["h1_scan"]
                self.assertTrue(h1_ambig["ok"] and h1_ambig["scanned"], h1_ambig)
                self.assertEqual(h1_ambig["admitted"], [])
                self.assertEqual(h1_ambig["decisions"][hid]["reason"], "unresolved_unknown")
                self.assertEqual(inject_calls_a2, 0)
                with hs.open_board_store(
                    board, open_ledger=False, open_activity=True, open_receiver=False
                ) as bs_after:
                    assert bs_after.activity_store is not None
                    atts_after = bs_after.activity_store.list_attempts(hid)
                self.assertEqual(len(atts_after), 2)
                self.assertEqual(atts_after[1].attempt_id, att2_id)
                self.assertEqual(
                    [a.status for a in atts_after],
                    ["delivered_unacked", "unknown"],
                )
            finally:
                hplugins.clear_published_gateway_message_host(marker)


if __name__ == "__main__":
    unittest.main()
