"""Producer-backed immediate handoff regression through first admission.

Exercises the real registered create tool with live post_tool_call observation,
normal recipient platform-handler factory activation and policy eligibility,
registered worker start/handoff on a shared board in a multiplexed Gateway,
exact-session positive/refusal admission controls, and bounded event-guarded
observation of the intended supervisor admission within 5s of handoff commit.
"""
import asyncio
from contextlib import closing
import inspect
import json
import os
import sqlite3
import sys
import threading
import time
import unittest

import test_host_driver as fixtures
from test_host_internal_reminder import PLUGIN


ADMISSION_TIMEOUT_S = 5.0
PLUGIN_TOOL_NAMES = (
    'kanban_start',
    'kanban_pause',
    'kanban_resume',
    'kanban_finish',
    'kanban_handoff',
    'kanban_ack',
    'kanban_progress',
    'kanban_manual_heartbeat',
)


def _registry_tool_map(registry):
    get_all_entries = getattr(registry, 'get_all_entries', None)
    if callable(get_all_entries):
        entries = get_all_entries()
        if isinstance(entries, dict):
            return {name: getattr(entry, 'schema', None) for name, entry in entries.items()}
        if entries is not None:
            tool_map = {}
            for entry in entries:
                name = getattr(entry, 'name', None)
                if name:
                    tool_map[name] = getattr(entry, 'schema', None)
            return tool_map
    raw_tools = getattr(registry, '_tools', None)
    if isinstance(raw_tools, dict):
        return {name: getattr(entry, 'schema', None) for name, entry in raw_tools.items()}
    tool_map = {}
    for item in registry.get_definitions():
        fn = item.get('function', item) if isinstance(item, dict) else {}
        name = fn.get('name')
        if name:
            tool_map[name] = fn
    return tool_map


def _resolve_registered_create_tool(registry, base_args):
    tool_map = _registry_tool_map(registry)
    if 'kanban_create' in tool_map:
        return 'kanban_create', dict(base_args)
    if 'kanban' in tool_map:
        schema = tool_map['kanban'] or {}
        params = schema.get('parameters') if isinstance(schema, dict) else {}
        props = params.get('properties') if isinstance(params, dict) else {}
        action_key = next(
            (key for key in ('action', 'command', 'operation') if isinstance(props, dict) and key in props),
            'action',
        )
        return 'kanban', {action_key: 'create', **base_args}
    kanban_names = sorted(name for name in tool_map if 'kanban' in name)
    raise AssertionError(f'No registered kanban create tool in registry; kanban_tools={kanban_names}')


def _invoke_registered_tool(handle_fn, tool_name, tool_args, *, task_id, session_id, tool_call_id, turn_id):
    optional = {
        'task_id': task_id,
        'session_id': session_id,
        'tool_call_id': tool_call_id,
        'turn_id': turn_id,
    }
    sig = inspect.signature(handle_fn)
    accepts_var_kw = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
    kwargs = optional if accepts_var_kw else {k: v for k, v in optional.items() if k in sig.parameters}
    return handle_fn(tool_name, tool_args, **kwargs)


class ProducerBackedHandoffTests(unittest.TestCase):
    def test_registered_worker_handoff_admits_activated_supervisor(self):
        env = fixtures.HostDriverTests()
        self.addCleanup(env.doCleanups)
        env.setUp()

        from gateway import run_plugin_injection, run_plugin_rewire, session, session_context
        from hermes_cli import lifecycle, plugins, plugins_manifest
        from hermes_cli.kanban_db_connect import connect_closing
        from tools import calls, kanban_tools
        from tools.registry import registry

        # Ensure stock kanban tools module is imported and registered.
        self.assertIsNotNone(kanban_tools)
        handle_fn = getattr(calls, 'handle_function_call', None)
        if handle_fn is None:
            import model_tools
            handle_fn = model_tools.handle_function_call

        pre_existing_tools = set(getattr(registry, '_tools', {}).keys()) if isinstance(getattr(registry, '_tools', None), dict) else set()

        def _cleanup_registry_tools():
            tools_dict = getattr(registry, '_tools', None)
            if isinstance(tools_dict, dict):
                for name in PLUGIN_TOOL_NAMES:
                    if name not in pre_existing_tools:
                        tools_dict.pop(name, None)

        self.addCleanup(_cleanup_registry_tools)

        worker, supervisor = 'syn-worker', 'syn-orch'
        board, tenant = 'board-prod', 't-prod'
        supervisor_chat, worker_chat = 'D00000001', 'D00000002'
        supervisor_user, worker_user = 'U00000001', 'U00000002'

        env._create_profile('default', orchestrator_profile=supervisor)
        policy = dict(
            version=2,
            boards=[dict(board=board, tenant=tenant, activity_tools=True)],
        )
        for profile in (worker, supervisor):
            env._write_config(profile, json.dumps({
                'plugins': {
                    'isolation': 'in_process',
                    'entries': {
                        PLUGIN: {
                            'allow_gateway_injection': True,
                            'settings': {'policy': policy},
                        },
                    },
                },
                'kanban': {'dispatch_in_gateway': False, 'reconcile_orphans': False},
            }))
        env._write_gateway_state(['default', supervisor, worker])
        directory = env._create_board(board)

        plugin = fixtures._load_package()
        hp = fixtures._import_mod('host_policy')
        root = fixtures.REPO_ROOT
        manifest = plugins_manifest.parse_manifest_file(root / 'plugin.yaml', root, 'user', '')
        observer_manifest = plugins_manifest.PluginManifest(
            name='test-post-tool-observer',
            version='0.1.0',
            source='user',
            path=str(root),
        )
        config = session.GatewayConfig(multiplex_profiles=True)
        store = session.SessionStore(env._hermes_home / 'sessions', config)
        self.addCleanup(store.close_all_db_handles)

        admissions = []
        admissions_lock = threading.Lock()
        observed_post_tool_calls = []
        expected_target = {'home': env._profile_dir(supervisor), 'session_key': None}
        signal_state = {'loop': None, 'event': None}

        class SyntheticAdapter:
            name = 'slack'

            def __init__(self, *, platform):
                self.platform = platform
                self.is_connected = True
                self._plugin_handlers_wired = {}

            async def send(self, *args, **kwargs):
                return {'ok': True}

        class SyntheticGateway(run_plugin_injection.GatewayPluginInjectionMixin):
            _running = True

            def __init__(self):
                self.session_store = store
                self._background_tasks = set()
                self.config = config
                self._gateway_loop = None

            def _served_profile_for_home(self, home):
                return next((p for p in (worker, supervisor) if env._profile_dir(p) == home), None)

            def _restored_source(self, entry):
                return entry.origin

            async def _dispatch_plugin_message_injection(self, **request):
                # Stop after stock admission, before adapter or model traffic.
                return False

            def inject(self, **request):
                accepted = self._schedule_plugin_message_injection(**request)
                record = {
                    'plugin_home': request['plugin_home'],
                    'session_key': request.get('session_key'),
                    'accepted': accepted,
                    'observed_at': time.monotonic(),
                    'content': request.get('content'),
                }
                with admissions_lock:
                    admissions.append(record)
                    loop_ref = signal_state['loop']
                    event_ref = signal_state['event']
                    if (
                        accepted
                        and loop_ref is not None
                        and event_ref is not None
                        and expected_target['session_key'] is not None
                        and record['plugin_home'] == expected_target['home']
                        and record['session_key'] == expected_target['session_key']
                    ):
                        loop_ref.call_soon_threadsafe(event_ref.set)
                return accepted

        def observe_post_tool_call(**kwargs):
            raw_result = kwargs.get('result')
            parsed = None
            if isinstance(raw_result, str):
                try:
                    parsed = json.loads(raw_result)
                except ValueError:
                    parsed = None
            elif isinstance(raw_result, dict):
                parsed = raw_result
            observed_post_tool_calls.append({
                'tool_name': kwargs.get('tool_name'),
                'args': dict(kwargs.get('args') or {}),
                'status': kwargs.get('status'),
                'error_type': kwargs.get('error_type'),
                'error_message': kwargs.get('error_message'),
                'hook_session_id': kwargs.get('session_id'),
                'result_task_id': parsed.get('task_id') if isinstance(parsed, dict) else None,
                'bound_session_key': session_context.bound_session_key(),
                'bound_session_id': session_context.bound_session_env('HERMES_SESSION_ID'),
                'bound_platform': session_context.bound_session_env('HERMES_SESSION_PLATFORM'),
                'bound_profile': session_context.bound_session_env('HERMES_SESSION_PROFILE'),
            })

        gateway = SyntheticGateway()

        async def _scenario():
            loop = asyncio.get_running_loop()
            gateway._gateway_loop = loop
            intended_admission = asyncio.Event()
            signal_state['loop'] = loop
            signal_state['event'] = intended_admission

            async def drain_gateway_tasks():
                pending = [t for t in list(gateway._background_tasks) if not t.done()]
                if pending:
                    await asyncio.gather(*pending)

            sessions = {}
            contexts = {}
            registered_managers = []
            sup_runner = None

            try:
                # 1. Register supervisor, verify eligibility, attach read-only post_tool_call
                #    observer, and activate recipient platform-handler factory on live loop.
                with env._enter_profile(supervisor):
                    sup_source = session.SessionSource(
                        session.Platform('slack'),
                        supervisor_chat,
                        user_id=supervisor_user,
                        profile=supervisor,
                    )
                    sup_entry = sessions[supervisor] = store.get_or_create_session(sup_source)
                    manager_sup = plugins.get_plugin_manager()
                    manager_sup._discovered = True
                    manager_sup._sweep_finished = True
                    manager_sup.set_gateway_message_injector(gateway, gateway.inject)
                    self.addCleanup(manager_sup.clear_gateway_message_injector, gateway)
                    self.addCleanup(manager_sup.unload)
                    registered_managers.append(manager_sup)

                    ctx_sup = contexts[supervisor] = plugins.PluginContext(manifest, manager_sup)
                    self.assertEqual(ctx_sup.process_role(), 'gateway')
                    self.assertTrue(ctx_sup._gateway_injection_allowed())
                    sup_scope = hp.PluginScope.capture_at_register(ctx_sup)
                    sup_scope_res = hp.scope_ok(sup_scope, at_register=False, check_session=False)
                    self.assertTrue(sup_scope_res.ok, sup_scope_res)
                    sup_pol_res = hp.load_policy(sup_scope, at_register=False, check_session=False)
                    self.assertTrue(sup_pol_res.ok, sup_pol_res)

                    plugin.register(ctx_sup)

                    observer_ctx = plugins.PluginContext(observer_manifest, manager_sup)
                    observer_ctx.register_hook('post_tool_call', observe_post_tool_call)
                    self.assertTrue(lifecycle.has_hook('post_tool_call'))

                    factories = run_plugin_rewire.snapshot_platform_factories(manager_sup, 'slack')
                    plugin_factories = [item for item in factories if item[1] == PLUGIN]
                    self.assertEqual(len(plugin_factories), 1, factories)
                    adapter_sup = SyntheticAdapter(platform=session.Platform('slack'))
                    run_plugin_rewire.wire_platform_handlers(adapter_sup, None, factories)

                    runners = [t for t in asyncio.all_tasks() if t.get_name() == 'kmw-runner']
                    self.assertEqual(len(runners), 1, runners)
                    sup_runner = runners[0]
                    self.assertFalse(sup_runner.done(), 'expected active kmw-runner after factory activation')

                # 2. Register worker on the same multiplexed Gateway.
                with env._enter_profile(worker):
                    wrk_source = session.SessionSource(
                        session.Platform('slack'),
                        worker_chat,
                        user_id=worker_user,
                        profile=worker,
                    )
                    wrk_entry = sessions[worker] = store.get_or_create_session(wrk_source)
                    manager_wrk = plugins.get_plugin_manager()
                    manager_wrk._discovered = True
                    manager_wrk._sweep_finished = True
                    manager_wrk.set_gateway_message_injector(gateway, gateway.inject)
                    self.addCleanup(manager_wrk.clear_gateway_message_injector, gateway)
                    self.addCleanup(manager_wrk.unload)
                    registered_managers.append(manager_wrk)

                    ctx_wrk = contexts[worker] = plugins.PluginContext(manifest, manager_wrk)
                    self.assertEqual(ctx_wrk.process_role(), 'gateway')
                    self.assertTrue(ctx_wrk._gateway_injection_allowed())
                    plugin.register(ctx_wrk)

                # Allow activated supervisor driver to start cleanly.
                await asyncio.sleep(0)
                if sup_runner.done() and not sup_runner.cancelled():
                    runner_exc = sup_runner.exception()
                    if runner_exc is not None:
                        raise runner_exc
                self.assertFalse(sup_runner.done(), 'supervisor kmw-runner exited unexpectedly')

                # 3. Exact-session admission controls before handoff: supervisor accepted, worker refused.
                with env._enter_profile(supervisor):
                    self.assertTrue(
                        ctx_sup.inject_message('control-supervisor', session_key=sup_entry.session_key)
                    )
                await drain_gateway_tasks()
                with admissions_lock:
                    self.assertEqual(
                        [(r['plugin_home'], r['session_key'], r['accepted']) for r in admissions],
                        [(env._profile_dir(supervisor), sup_entry.session_key, True)],
                    )
                    admissions.clear()

                with env._enter_profile(worker):
                    self.assertFalse(
                        ctx_wrk.inject_message('control-worker-cross-session', session_key=sup_entry.session_key)
                    )
                await drain_gateway_tasks()
                with admissions_lock:
                    self.assertEqual(
                        [(r['plugin_home'], r['session_key'], r['accepted']) for r in admissions],
                        [(env._profile_dir(worker), sup_entry.session_key, False)],
                    )
                    admissions.clear()
                    expected_target['session_key'] = sup_entry.session_key
                intended_admission.clear()

                print('controls: supervisor accepted, worker refused', file=sys.stderr)

                # 4. Real registered create turn under supervisor session context with live post_tool_call.
                create_tool_name, create_args = _resolve_registered_create_tool(
                    registry,
                    {
                        'board': board,
                        'title': 'Producer-backed handoff review',
                        'assignee': worker,
                        'tenant': tenant,
                    },
                )

                def _run_supervisor_create():
                    with env._enter_profile(supervisor):
                        tokens = session_context.set_session_vars(
                            platform='slack',
                            chat_id=supervisor_chat,
                            profile=supervisor,
                            session_key=sup_entry.session_key,
                            session_id=sup_entry.session_id,
                        )
                        try:
                            raw = _invoke_registered_tool(
                                handle_fn,
                                create_tool_name,
                                create_args,
                                task_id=sup_entry.session_id,
                                session_id=sup_entry.session_id,
                                tool_call_id='call-create-1',
                                turn_id='turn-create-1',
                            )
                            return json.loads(raw) if isinstance(raw, str) else raw
                        finally:
                            session_context.clear_session_vars(tokens)

                created = await asyncio.to_thread(_run_supervisor_create)
                self.assertIn('task_id', created, created)
                scope = {'board': board, 'task_id': created['task_id']}

                self.assertEqual(
                    len(observed_post_tool_calls),
                    1,
                    f'expected real post_tool_call observation for create; got {observed_post_tool_calls}',
                )
                obs = observed_post_tool_calls[0]
                self.assertEqual(obs['tool_name'], create_tool_name)
                self.assertEqual(obs['status'], 'ok', obs)
                self.assertIsNone(obs['error_type'], obs)
                self.assertIsNone(obs['error_message'], obs)
                self.assertEqual(obs['bound_session_key'], sup_entry.session_key)
                self.assertEqual(obs['bound_platform'], 'slack')
                self.assertEqual(obs['bound_session_id'], sup_entry.session_id)
                self.assertEqual(obs['bound_profile'], supervisor)
                self.assertEqual(obs['args'].get('board'), board)
                self.assertEqual(obs['args'].get('tenant'), tenant)
                self.assertEqual(obs['args'].get('assignee'), worker)
                self.assertEqual(obs['result_task_id'], created['task_id'])

                with env._enter_profile(supervisor):
                    with connect_closing(board=board) as conn:
                        task = plugin.db.get_task(conn, scope['task_id'])
                self.assertEqual(task.id, created['task_id'])
                self.assertEqual(task.tenant, tenant)
                self.assertEqual(task.assignee, worker)
                self.assertEqual(task.created_by, supervisor)
                self.assertEqual(task.session_id, sup_entry.session_id)

                # 5. Registered worker start and handoff on the same shared board.
                def _run_worker_start_and_handoff():
                    with env._enter_profile(worker):
                        tokens = session_context.set_session_vars(
                            platform='slack',
                            chat_id=worker_chat,
                            profile=worker,
                            session_key=wrk_entry.session_key,
                            session_id=wrk_entry.session_id,
                        )
                        try:
                            tool_map = _registry_tool_map(registry)
                            for tool_name in ('kanban_start', 'kanban_handoff'):
                                self.assertIn(
                                    tool_name,
                                    tool_map,
                                    f'{tool_name!r} missing from merged worker registry; '
                                    f'kanban_tools={sorted(n for n in tool_map if "kanban" in n)}',
                                )
                                self.assertIsNotNone(
                                    registry.get_entry(tool_name),
                                    f'{tool_name!r} missing from scoped registry.get_entry() in worker context',
                                )
                            started_raw = _invoke_registered_tool(
                                handle_fn,
                                'kanban_start',
                                dict(scope),
                                task_id=wrk_entry.session_id,
                                session_id=wrk_entry.session_id,
                                tool_call_id='call-start-1',
                                turn_id='turn-worker-1',
                            )
                            started_obj = json.loads(started_raw) if isinstance(started_raw, str) else started_raw
                            self.assertTrue(started_obj.get('ok'), started_obj)
                            report_obj = {
                                **scope,
                                'run_id': started_obj['run_id'],
                                'request_id': 'producer-report-1',
                                'recipient': supervisor,
                                'report': 'intermediate',
                                'summary': 'Ready for supervisor inspection',
                                'completed': 'Checks complete',
                                'remaining': 'Supervisor review',
                                'next_action': 'Inspect and acknowledge',
                            }
                            t_before = time.monotonic()
                            handoff_raw = _invoke_registered_tool(
                                handle_fn,
                                'kanban_handoff',
                                report_obj,
                                task_id=wrk_entry.session_id,
                                session_id=wrk_entry.session_id,
                                tool_call_id='call-handoff-1',
                                turn_id='turn-worker-2',
                            )
                            t_after = time.monotonic()
                            handoff_obj = json.loads(handoff_raw) if isinstance(handoff_raw, str) else handoff_raw
                            return started_obj, report_obj, handoff_obj, t_before, t_after
                        finally:
                            session_context.clear_session_vars(tokens)

                started, report, result, commit_started_at, committed_at = await asyncio.to_thread(
                    _run_worker_start_and_handoff
                )
                self.assertTrue(result.get('ok'), result)
                self.assertTrue(result['persistence']['persisted'])
                self.assertFalse(result['ack']['acked'])

                with closing(sqlite3.connect((directory / PLUGIN / 'activity.db').as_uri() + '?mode=ro', uri=True)) as db:
                    rows = db.execute(
                        'SELECT event_type, actor_id, body FROM handoff_events JOIN comments USING(comment_id) '
                        'WHERE handoff_id=?',
                        (result['persistence']['handoff_id'],),
                    ).fetchall()
                self.assertEqual([(kind, actor) for kind, actor, _ in rows], [('handoff.created', worker)])
                self.assertIn(report['summary'], rows[0][2])

                target = store.lookup_by_session_id(task.session_id)
                self.assertEqual(target.session_key, sup_entry.session_key)
                self.assertNotEqual(target.session_key, wrk_entry.session_key)

                # 6. Bounded event-guarded observation of first supervisor admission (<= 5s).
                try:
                    await asyncio.wait_for(intended_admission.wait(), timeout=ADMISSION_TIMEOUT_S)
                    admitted = True
                except asyncio.TimeoutError:
                    admitted = False
                await drain_gateway_tasks()

                if sup_runner.done() and not sup_runner.cancelled():
                    runner_exc = sup_runner.exception()
                    if runner_exc is not None:
                        raise runner_exc

                with admissions_lock:
                    captured = list(admissions)

                accepted_intended = [
                    r for r in captured
                    if r['accepted']
                    and r['plugin_home'] == env._profile_dir(supervisor)
                    and r['session_key'] == target.session_key
                ]
                latency_from_commit = (
                    round(accepted_intended[0]['observed_at'] - committed_at, 4)
                    if accepted_intended
                    else None
                )
                print(
                    'pid',
                    os.getpid(),
                    'topology=multiplex',
                    'create_tool',
                    create_tool_name,
                    'post_tool_call',
                    obs['status'],
                    'driver_active',
                    not sup_runner.done(),
                    'pending',
                    rows[0][:2],
                    'admitted',
                    admitted,
                    'latency_s',
                    latency_from_commit,
                    'admissions',
                    [(r['plugin_home'], r['session_key'], r['accepted']) for r in captured],
                    file=sys.stderr,
                )

                self.assertEqual(
                    len(accepted_intended),
                    1,
                    f'expected one accepted supervisor admission within {ADMISSION_TIMEOUT_S}s; '
                    f'captured={[(r["plugin_home"], r["session_key"], r["accepted"]) for r in captured]}',
                )
                self.assertEqual(
                    [(r['plugin_home'], r['session_key'], r['accepted']) for r in captured],
                    [(env._profile_dir(supervisor), target.session_key, True)],
                )
                latency_s = accepted_intended[0]['observed_at'] - commit_started_at
                self.assertGreaterEqual(latency_s, 0.0)
                self.assertLessEqual(latency_s, ADMISSION_TIMEOUT_S)
            finally:
                for mgr in reversed(registered_managers):
                    try:
                        mgr.unload()
                    except Exception:
                        pass
                runners = [t for t in asyncio.all_tasks() if t.get_name() == 'kmw-runner']
                if runners:
                    await asyncio.wait(runners, timeout=5.0)
                    for runner in runners:
                        if not runner.done():
                            runner.cancel()
                    await asyncio.gather(*runners, return_exceptions=True)
                pending_bg = [t for t in list(gateway._background_tasks) if not t.done()]
                if pending_bg:
                    await asyncio.wait(pending_bg, timeout=5.0)

        asyncio.run(_scenario())


if __name__ == '__main__':
    unittest.main()
