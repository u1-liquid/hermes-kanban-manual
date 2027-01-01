"""Stock Gateway owner turns with offline Slack transport and model."""
import asyncio
import json
import os
from pathlib import Path
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import test_host_local_receipt as fixture

CHAT = 'D00000002'
PEER = 'U00000002'
BOARD = 'board-lr'
CARD = 't_10000002'


class OwnerFIFO(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.fx = fixture.HostLocalReceiptTests()
        self.addCleanup(self.fx.doCleanups)
        self.fx.setUp()
        self.enterContext(self.fx._enter_profile('default'))
        self.fx._write_gateway_state(['default'])
        with (self.fx._hermes_home / 'config.yaml').open('x') as profile:
            profile.write('''platform_toolsets: {slack: [kanban]}
auxiliary: {title_generation: {enabled: false}}
plugins:
  isolation: in_process
  entries:
    hermes-kanban-manual:
      allow_gateway_injection: true
      settings:
        policy:
          version: 2
          boards: [{board: board-lr, tenant: t-lr, activity_tools: true}]
kanban: {dispatch_in_gateway: false, reconcile_orphans: false, orchestrator_profile: default}
''')
        self.fx._create_board(BOARD)
        self.stub = fixture._LoopbackOpenAIStub()
        self.addCleanup(self.stub.close)
        self.stub.mode = 'inspect'

    async def prepare(self, thread=None, resume=False):
        from gateway.config import Platform, PlatformConfig, GatewayConfig
        from gateway.platforms.base import MessageEvent
        from gateway.run import GatewayRunner
        from gateway.session_authority import initialize_session_authority
        from gateway.session_automation import wake_route_envelope
        from plugins.platforms.slack.adapter import SlackAdapter

        stock = Path(os.environ['PYTHONPATH']).resolve()
        for cls in (GatewayRunner, SlackAdapter, initialize_session_authority):
            module = sys.modules[cls.__module__]
            self.assertEqual(Path(module.__file__).resolve(), stock.joinpath(*module.__name__.split('.')).with_suffix('.py'))
        ctx, self.manager = self.fx._make_real_ctx('default')
        self.assertEqual(Path(self.manager.owner_home), self.fx._hermes_home)
        self.assertTrue(ctx._gateway_injection_allowed())
        cfg = PlatformConfig(enabled=True, typing_indicator=False)
        config = GatewayConfig(multiplex_profiles=True, platforms={Platform.SLACK: cfg})
        config._runtime_profile_homes = [('default', self.fx._hermes_home)]
        r = self.runner = GatewayRunner(config)
        self.addCleanup(r.session_store.close_all_db_handles)
        r._gateway_loop = asyncio.get_running_loop()
        r._running = True
        self.auth = await initialize_session_authority(r, profile_id=str(self.fx._hermes_home), instance_id='fifo')
        r._install_plugin_message_injector()
        self.addCleanup(r._clear_plugin_message_injector)
        self.assertEqual(ctx.process_role(), 'gateway')
        self.reg = fixture._import_mod('host_driver').wire_host_driver(ctx)
        self.assertTrue(self.reg.registered, self.reg.reason)
        clock = fixture._import_mod('handoff').SyntheticClock(fixture.BASE_TS + 1200)
        self.reg.delivery._clock = self.reg.driver._engine._clock = clock.now
        self.reg.delivery._wait_timeout_seconds = 5
        a = self.adapter = SlackAdapter(cfg)
        r.adapters[Platform.SLACK] = a
        r._wire_adapter_handlers(a, busy_text_mode=r._busy_text_mode)
        self.addAsyncCleanup(self.stop)
        self.posts = AsyncMock(return_value={'ok': True, 'ts': '123.456'})
        a._app = SimpleNamespace(client=SimpleNamespace(chat_postMessage=self.posts))
        a._mark_connected()
        a._wire_plugin_handlers(a._app)
        self.assertIsNotNone(self.reg.driver.task)
        source = a.build_source(chat_id=CHAT, chat_type='dm', user_id=PEER, user_name=PEER, thread_id=thread)
        pairing = r._pairing_store_for(source)
        self.assertTrue(pairing.approve_code('slack', pairing.generate_code('slack', PEER)))
        self.key = r.session_store._generate_session_key(source)
        r._session_state(self.key).conversation.model_override = dict(
            model='stub:default', provider='custom', api_key='syn-stub-key',
            base_url=self.stub.base_url, api_mode='chat_completions')
        await a.handle_message(MessageEvent(text='initial', source=source, message_id='123.000'))
        await asyncio.wait_for(asyncio.gather(*a._background_tasks), 30)
        self.assertIn('Ordinary reply.', [call.kwargs['text'] for call in self.posts.await_args_list])
        self.posts.reset_mock()
        entry = r.session_store.lookup_by_session_key(self.key)
        self.assertIsNotNone(wake_route_envelope(self.auth, entry))
        self.raw = entry.session_id
        self.sid = self.auth.logical_owner(self.raw)
        await self.drain()
        self.assertEqual(await self.rows(), [(False, 'completed')])
        self.claim(resume)
        self.start = len(self.stub.requests)

    def claim(self, resume):
        from gateway import session_context
        from hermes_cli.kanban_db_connect import connect_closing
        plugin = fixture._load_package()

        def action(name, **extra):
            result = json.loads(plugin.handle(name, dict(board=BOARD, task_id=CARD, **extra)))
            self.assertTrue(result['ok'], result)
            return result['run_id']

        with self.fx._enter_profile('default'), connect_closing(board=BOARD) as conn:
            conn.execute("INSERT INTO tasks(id,title,status,assignee,tenant,created_at,session_id) "
                         "VALUES (?,?,'ready','default','t-lr',?,'creator')", (CARD, CARD, fixture.BASE_TS))
            conn.commit()
            tokens = session_context.set_session_vars(platform='slack', chat_id=CHAT, profile='default',
                                                      session_key=self.key, session_id=self.raw)
            try:
                with patch('time.time', return_value=fixture.BASE_TS):
                    self.run_id = action('start')
                    if resume:
                        old = self.run_id
                        action('pause', run_id=old)
                        self.run_id = action('resume')
                        self.assertNotEqual(self.run_id, old)
            finally:
                session_context.clear_session_vars(tokens)
            run = plugin.db.get_run(conn, self.run_id)
            self.assertEqual(run.metadata['manual_session'], [self.key, self.raw, 'slack'])
            self.assertEqual(plugin.db.get_task(conn, CARD).session_id, 'creator')

    async def stop(self):
        if hasattr(self, 'sid'):
            await self.drain()
        task = self.reg.driver.task
        self.reg.unload()
        if task:
            await asyncio.gather(task, return_exceptions=True)
            self.assertTrue(task.done())
            if not task.cancelled():
                task.result()
        if self.adapter._background_tasks:
            await asyncio.wait_for(asyncio.gather(*self.adapter._background_tasks), 15)
        await self.adapter.disconnect()
        if hasattr(self, 'key'):
            self.runner._evict_cached_agent(self.key)

    async def drain(self):
        task = self.auth.sessions[self.sid].task
        if task:
            await asyncio.wait_for(asyncio.shield(task), 30)

    async def rows(self):
        from gateway.session_authority import admission_row
        from gateway.run_plugin_injection import _plugin_admission
        records = await self.auth.persistence.aio.admissions.list(session_id=self.sid, pending_only=False)
        return [(_plugin_admission(admission_row(row)), row.outcome if row.status == 'terminal' else str(row.status))
                for row in records]

    def turns(self):
        return [r for r in self.stub.requests[self.start:] if r['profile'] == 'default' and r['messages']]

    async def check_turn(self, thread=None):
        result = await self.reg.driver.tick_once(self.adapter)
        delivery, = result['boards'][BOARD]['deliveries']
        self.assertEqual(delivery['status'], 'accepted', delivery)
        await self.drain()
        self.assertEqual(await self.rows(), [(False, 'completed'), (True, 'completed')])
        first, final = self.turns()
        self.assertIn(f'task_id={CARD} run_id={self.run_id}', first['user_text'])
        call, = [c for m in final['messages'] for c in m.get('tool_calls', [])]
        self.assertEqual(call['function']['name'], 'kanban_show')
        self.assertEqual(json.loads(call['function']['arguments']), {'board': BOARD, 'task_id': CARD})
        tool, = [m for m in final['messages'] if m['role'] == 'tool']
        self.assertEqual(tool['tool_call_id'], call['id'])
        shown = json.loads(tool['content'])
        self.assertEqual((shown['task']['id'], shown['task']['current_run_id']), (CARD, self.run_id))
        run, = [row for row in shown['runs'] if row['id'] == self.run_id]
        self.assertEqual((run['profile'], run['status']), ('default', 'running'))
        posts = [(call.kwargs['channel'], call.kwargs.get('thread_ts'), call.kwargs['text'])
                 for call in self.posts.await_args_list]
        print('kanban_show', CARD, self.run_id, self.key, posts, flush=True)
        self.assertEqual({chat for chat, _, _ in posts}, {CHAT})
        self.assertIn((CHAT, thread, 'Status checked.'), posts)

    async def test_start(self):
        await self.prepare()
        await self.check_turn()

    async def test_resume_thread(self):
        await self.prepare(thread='122.000', resume=True)
        await self.check_turn('122.000')

    async def test_queued_reset(self):
        await self.prepare()
        # Rotate the real store after admission while the nonce is still pending.
        mon = sys.monitoring
        code = self.runner._dispatch_plugin_message_injection.__code__
        pending = []

        def rotate(*_):
            pending.extend(item.session for item in self.reg.delivery._pending.values())
            self.runner.session_store.reset_session(self.key)

        mon.use_tool_id(mon.DEBUGGER_ID, 'queued-reset')
        try:
            mon.register_callback(mon.DEBUGGER_ID, mon.events.PY_START, rotate)
            mon.set_local_events(mon.DEBUGGER_ID, code, mon.events.PY_START)
            result = await self.reg.driver.tick_once(self.adapter)
        finally:
            mon.clear_tool_id(mon.DEBUGGER_ID)
            mon.free_tool_id(mon.DEBUGGER_ID)
        self.assertEqual(pending, [(self.key, self.raw, 'slack')])
        delivery, = result['boards'][BOARD]['deliveries']
        self.assertEqual(delivery['status'], 'unknown', delivery)
        replacement = self.runner.session_store.lookup_by_session_key(self.key)
        self.assertNotEqual(replacement.session_id, self.raw)
        self.sid = self.auth.logical_owner(replacement.session_id)
        await self.drain()
        self.assertEqual(await self.rows(), [(True, 'completed')])
        request, = self.turns()
        self.assertTrue(request['user_text'].startswith('KMW-CHECK/2 kind=stale '))
        self.assertNotIn(CARD, request['user_text'])
        self.assertFalse(any(m['role'] == 'tool' for m in request['messages']))
