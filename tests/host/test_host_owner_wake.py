"""Manual claims made in a Gateway turn must wake that turn's session only."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import test_host_driver as fixtures
from test_host_internal_reminder import PLUGIN, PRIVATE

BOARD = 'board-wire'
OWNER = 'syn-worker'
TENANT = 't-wire'


class OwnerWakeTests(unittest.TestCase):
    def setUp(self):
        self.env = fixtures.HostDriverTests()
        self.addCleanup(self.env.doCleanups)
        self.env.setUp()
        self.env._create_profile('default', orchestrator_profile='syn-orch')
        self.env._create_profile('syn-orch')
        self.env._write_gateway_state(['default', 'syn-orch', OWNER])
        self.env._create_board(BOARD)
        self.clock = self.enterContext(patch('time.time', return_value=fixtures.BASE_TS))
        self.attempts = []
        self.turns = []
        self.inspections = []
        self.wrong_key = False
        self.uncertain = False
        self.errors = []
        self.queued = lambda: None
        self.plugin = fixtures._load_package()
        self.driver = fixtures._import_mod('host_driver')

    def setup_claim(self, configured=False, platform='slack', h1='slack'):
        from agent import turn_context
        from gateway import run_plugin_injection
        from gateway import session, session_context
        from hermes_cli import plugins, plugins_manifest, plugins_injection
        from hermes_cli.kanban_db_connect import connect_closing
        from tools import kanban_tools
        db = self.plugin.db
        if os.getenv('PYTHONPATH'):
            for mod in (db, session, session_context, plugins, plugins_injection, plugins_manifest, turn_context, run_plugin_injection,
                        kanban_tools, sys.modules[connect_closing.__module__]):
                self.assertTrue(any(Path(mod.__file__).resolve().is_relative_to(Path(p).resolve())
                                    for p in os.environ['PYTHONPATH'].split(os.pathsep) if p), mod)
        self.assertNotIn('HERMES_KANBAN_CLAIM_TTL_SECONDS', os.environ)
        policy = {'version': 2, 'boards': [{'board': BOARD, 'tenant': TENANT, 'activity_tools': True}]}
        if configured:
            policy['self_delivery'] = {'origin': dict(PRIVATE, profile=OWNER, platform=h1)}
        entry = {'allow_gateway_injection': True, 'settings': {'policy': policy}}
        self.env._write_config(OWNER, json.dumps({
            'plugins': {'isolation': 'in_process', 'entries': {PLUGIN: entry}},
            'kanban': {'dispatch_in_gateway': False, 'reconcile_orphans': False},
        }))
        self.enterContext(self.env._enter_profile(OWNER))
        manager = plugins.get_plugin_manager()
        self.manager = manager
        manager.set_gateway_message_injector(self, self.inject)
        self.addCleanup(manager.clear_gateway_message_injector, self)
        self.addCleanup(manager.unload)
        root = fixtures.REPO_ROOT
        manifest = plugins_manifest.parse_manifest_file(root / 'plugin.yaml', root, 'user', '')
        ctx = plugins.PluginContext(manifest, manager)
        self.assertTrue(ctx._gateway_injection_allowed())
        self.reg = self.driver.wire_host_driver(ctx)
        self.assertTrue(self.reg.registered, self.reg.reason)
        if self.reg.delivery is not None:
            self.reg.delivery._wait_timeout_seconds = 0.05
        self.addCleanup(self.reg.unload)
        self.conn = self.enterContext(connect_closing(board=BOARD))
        self.task = db.create_task(self.conn, title='work', assignee=OWNER, created_by='default',
                                   tenant=TENANT, session_id='creator', board=BOARD)
        home = self.env._profile_dir(OWNER)
        config = session.GatewayConfig(multiplex_profiles=True)
        self.store = session.SessionStore(home / 'sessions', config)
        self.addCleanup(self.store.close_all_db_handles)
        self.source = session.SessionSource(session.Platform(platform), 'D00000002', user_id='U00000002', profile=OWNER)
        entry = self.store.get_or_create_session(self.source)
        self.key, self.raw = entry.session_key, entry.session_id
        test = self

        class OfflineGateway(run_plugin_injection.GatewayPluginInjectionMixin):
            _running = True
            async_session_store = session.AsyncSessionStore(test.store)

            def _served_profile_for_home(self, path):
                return OWNER if path == home else None

            def _resolve_profile_home_for_source(self, source):
                return home if source.profile == OWNER else None

            def _restored_source(self, entry):
                return entry.origin

            async def _authorize_source_prepared(self, source, check):
                return check()

            def _is_user_authorized_for_source(self, source, **kwargs):
                return source.user_id == test.source.user_id

            def _delivery_adapter_for(self, source):
                return test

        self.gateway = OfflineGateway()
        self.gateway.config = config
        tokens = session_context.set_session_vars(platform=platform, chat_id=self.source.chat_id, profile=OWNER,
                                                  session_key=self.key, session_id=self.raw)
        try:
            self.run_id = self.action('start')['run_id']
        finally:
            session_context.clear_session_vars(tokens)
        self.engine = self.reg.driver._engine

    def inject(self, **request):
        self.attempts.append(request)
        if self.uncertain:
            return False
        try:
            self.queued()
            return asyncio.run(self.gateway._dispatch_plugin_message_injection(**request))
        except Exception as exc:
            self.errors.append(exc)
            raise

    async def handle_message(self, event):
        from gateway import session_context
        from agent import turn_context
        from tools import kanban_tools
        meta = event.metadata
        self.assertTrue(meta['gateway_session_strict'])
        sid, key = meta['gateway_session_id'], meta['gateway_session_key']
        if self.wrong_key:
            key += ':other'
        platform = event.source.platform.value
        tokens = session_context.set_session_vars(platform=platform, chat_id=event.source.chat_id, profile=OWNER,
                                                  session_key=key, session_id=sid)
        try:
            agent = SimpleNamespace(model='offline', session_id=sid, platform=platform)
            for text in (event.text, 'ordinary reply'):
                context = turn_context._collect_pre_llm_call_context(
                    agent, effective_task_id='test', turn_id=str(len(self.turns)), original_user_message=text,
                    messages=[], conversation_history=[])
                self.turns.append((sid, key, context))
                if context:
                    self.assertNotIn('KMW-RECEIPT', context)
                    board, task, run, owner = re.search(
                        r'board=(\S+) task_id=(\S+) run_id=(\d+) assignee=(\S+)\.', context).groups()
                    shown = json.loads(kanban_tools._handle_show({'board': board, 'task_id': task}))
                    current = shown['task']['current_run_id']
                    row, = [r for r in shown['runs'] if r['id'] == current]
                    self.assertEqual((int(run), owner), (current, row['profile']))
                    self.inspections.append((sid, key, board, shown['task']['id'], current, row['status']))
        finally:
            session_context.clear_session_vars(tokens)

    def action(self, action, **extra):
        result = json.loads(self.plugin.handle(action, dict(board=BOARD, task_id=self.task, **extra)))
        self.assertTrue(result['ok'], result)
        return result

    def scan(self):
        result = self.engine.run_boards()
        self.assertTrue(result['ok'], result)
        self.assertTrue(result['boards'][BOARD]['ok'], result)
        return result

    def stale(self, accepted=True):
        db = self.plugin.db
        run = db.get_run(self.conn, self.run_id)
        self.assertEqual((run.profile, run.claim_lock, run.worker_pid), (OWNER, 'manual:' + OWNER, None))
        self.assertEqual(run.claim_expires, run.started_at + db.DEFAULT_CLAIM_TTL_SECONDS)
        self.clock.return_value = run.started_at + self.driver.CADENCE_SECONDS
        self.scan()
        self.assertEqual(self.attempts, [])
        self.assertLess(self.clock.return_value, run.claim_expires)
        self.assertTrue(db.heartbeat_claim(self.conn, self.task, claimer=run.claim_lock))
        self.clock.return_value += self.driver.CADENCE_SECONDS
        task = db.get_task(self.conn, self.task)
        self.assertEqual((task.session_id, task.current_run_id, task.worker_pid), ('creator', self.run_id, None))
        self.assertLess(self.clock.return_value, min(task.claim_expires, db.get_run(self.conn, self.run_id).claim_expires))
        snap, = self.driver.host_board.read_board_snapshots(BOARD)
        cp = self.driver.card_predicate
        decision = cp.evaluate_card_predicate(snap, now_ts=self.clock.return_value,
                                              approved_scopes=[cp.ApprovedBoardScope(BOARD, TENANT)])
        self.assertTrue(decision.eligible, decision)
        result = self.scan()
        if self.errors:
            raise self.errors[0]
        self.assertEqual([r.get('session_key') for r in self.attempts], [self.key], result)
        self.assertIsNone(self.attempts[0].get('origin'))
        delivery, = result['boards'][BOARD]['deliveries']
        self.assertEqual(delivery['status'], 'accepted' if accepted else 'unknown')
        if self.uncertain:
            self.assertEqual(delivery['reason'], 'inject_returned_false')
            self.assertEqual(self.turns, [])
            self.clock.return_value += self.driver.CADENCE_SECONDS
            self.scan()
            self.assertEqual(len(self.attempts), 1)
            return
        check, ordinary = self.turns
        self.assertEqual(ordinary[2], '')
        if not accepted:
            self.assertEqual(check[2], '')
            self.assertEqual(self.inspections, [])
            return
        self.assertEqual(check[:2], (self.raw, self.key))
        self.assertIn(self.task, check[2], result)
        self.assertIn(str(self.run_id), check[2])
        self.assertEqual(self.inspections, [(self.raw, self.key, BOARD, self.task, self.run_id, 'running')])
        self.assertEqual(db.get_task(self.conn, self.task).current_run_id, self.run_id)
        self.assertEqual(db.get_run(self.conn, self.run_id).status, 'running')
        self.scan()
        self.assertEqual(len(self.attempts), 1)

    def check_connect(self, platform, h1, reconnect=False, missing=False):
        self.setup_claim(True, platform, h1)
        self.clock.return_value += 2 * self.driver.CADENCE_SECONDS
        snap, = self.driver.host_board.read_board_snapshots(BOARD)
        cp = self.driver.card_predicate
        self.assertTrue(cp.evaluate_card_predicate(snap, now_ts=self.clock.return_value,
                        approved_scopes=[cp.ApprovedBoardScope(BOARD, TENANT)]).eligible)

        async def connect():
            loop = asyncio.get_running_loop()
            loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
            factories = [f for f, name in self.manager.get_platform_handler_factories(platform) if name == PLUGIN]
            self.assertEqual(len(factories), 1)
            if reconnect:
                h1_factory, = [f for f, name in self.manager.get_platform_handler_factories(h1) if name == PLUGIN]
                h1_factory(None, fixtures._FakeAdapter())
            if not missing:
                for _ in range(2):
                    factories[0](None, fixtures._FakeAdapter(connected=not reconnect))
            runners = [t for t in asyncio.all_tasks() if t.get_name() == 'kmw-runner']
            self.assertEqual(len(runners), 1)
            try:
                started = asyncio.Event()
                loop.call_soon(started.set)
                await started.wait()
                await asyncio.to_thread(len, self.attempts)
                if reconnect:
                    self.assertEqual(platform not in self.reg.delivery._adapters, missing)
                    self.assertEqual(self.attempts, [])
                    factories[0](None, fixtures._FakeAdapter())
                    self.assertIs(self.reg.driver.task, runners[0])
                    self.clock.return_value += self.driver.CADENCE_SECONDS
                    await asyncio.to_thread(self.scan)
            finally:
                self.reg.unload()
                await asyncio.wait(runners, timeout=5)
                if not runners[0].cancelled():
                    runners[0].result()
        asyncio.run(connect())
        if self.errors:
            raise self.errors[0]
        self.assertEqual([a['session_key'] for a in self.attempts], [self.key])
        self.assertEqual(self.inspections, [(self.raw, self.key, BOARD, self.task, self.run_id, 'running')])

    def test_connect_same(self):
        self.check_connect('slack', 'slack')

    def test_claimant_generic(self):
        self.setup_claim(platform='matrix')
        self.stale()

    def test_claimant_generic_connect(self):
        self.check_connect('matrix', 'syn')

    def test_connect_independent_h1(self):
        self.check_connect('slack', 'syn')

    def test_connect_target_reappears(self):
        self.check_connect('slack', 'syn', reconnect=True)

    def test_connect_target_not_registered_yet(self):
        self.check_connect('slack', 'syn', reconnect=True, missing=True)

    def check_claim_read(self, fault):
        self.setup_claim()
        self.clock.return_value += 2 * self.driver.CADENCE_SECONDS
        claim = self.reg.delivery._claim_session
        connect = sqlite3.connect
        hits = []

        def busy():
            hits.append(fault)
            error = sqlite3.OperationalError('database is locked')
            error.sqlite_errorcode = sqlite3.SQLITE_BUSY
            raise error

        class BusyConnection(sqlite3.Connection):
            def execute(self, sql, *args):
                if sql.startswith('SELECT r.metadata'):
                    busy()
                return super().execute(sql, *args)

        def open_db(*args, **kwargs):
            if fault == 'connect':
                busy()
            return connect(*args, **kwargs, factory=BusyConnection)

        def read(*args, **kwargs):
            with patch.object(sqlite3, 'connect', open_db):
                return claim(*args, **kwargs)

        with patch.object(self.reg.delivery, '_claim_session', read):
            first = self.scan()
        self.assertEqual(hits, [fault])
        self.assertEqual(self.attempts, [])
        self.scan()
        self.assertEqual(self.attempts, [])
        self.clock.return_value += self.driver.CADENCE_SECONDS
        self.scan()
        self.scan()
        self.assertEqual([a['session_key'] for a in self.attempts], [self.key], first)
        self.assertEqual(self.inspections, [(self.raw, self.key, BOARD, self.task, self.run_id, 'running')])
        delivery, = first['boards'][BOARD]['deliveries']
        self.assertEqual(delivery['status'], 'transient_non_send')

    def test_busy_claim_connect(self):
        self.check_claim_read('connect')

    def test_busy_claim_execute(self):
        self.check_claim_read('execute')

    def test_non_storage_claim_failure_does_not_retry(self):
        self.setup_claim()
        self.clock.return_value += 2 * self.driver.CADENCE_SECONDS
        with patch.object(self.reg.delivery, '_claim_session', side_effect=RuntimeError()) as read:
            self.scan()
        read.assert_called_once()
        self.clock.return_value += self.driver.CADENCE_SECONDS
        self.scan()
        self.assertEqual(self.attempts, [])

    def check_receipt_clock(self, offset):
        self.env._create_profile('default', orchestrator_profile=OWNER)
        self.setup_claim(configured=True)
        delivery = self.reg.delivery
        insert = delivery._insert_receiver_nonce
        writes = []

        def write(**kwargs):
            result = insert(**kwargs)
            delivery._clock = lambda: None if offset is None else expiry + offset
            writes.append(result[0])
            return result

        self.clock.return_value += self.driver.CADENCE_SECONDS
        self.scan()
        self.assertTrue(self.plugin.db.heartbeat_claim(self.conn, self.task, claimer='manual:' + OWNER))
        self.clock.return_value += self.driver.CADENCE_SECONDS
        expiry = self.plugin.db.get_run(self.conn, self.run_id).claim_expires
        self.assertLess(self.clock.return_value, expiry)
        with patch.object(delivery, '_insert_receiver_nonce', write):
            self.scan()
        self.assertEqual(self.errors, [])
        self.assertEqual(writes, [True])
        self.assertEqual([a['session_key'] for a in self.attempts], [self.key])
        self.assertEqual(self.inspections, [] if offset is None else [
            (self.raw, self.key, BOARD, self.task, self.run_id, 'running')])
        prompt = self.turns[0][2]
        slot = (OWNER, self.raw, BOARD, TENANT, self.task, self.run_id)
        self.assertEqual(('Continue only' in prompt, 'Read-only' in prompt, slot in delivery._inspection_slots),
                         (offset == -1, offset in (0, 1), offset == -1))

    def test_receipt_before_expiry(self):
        self.check_receipt_clock(-1)

    def test_receipt_at_expiry(self):
        self.check_receipt_clock(0)

    def test_receipt_after_expiry(self):
        self.check_receipt_clock(1)

    def test_receipt_clock_failure(self):
        self.check_receipt_clock(None)

    def check_inspection_clock(self, offset, *, fail=False):
        self.env._create_profile('default', orchestrator_profile=OWNER)
        self.setup_claim(configured=True)
        self.clock.return_value += self.driver.CADENCE_SECONDS
        self.scan()
        self.assertTrue(self.plugin.db.heartbeat_claim(self.conn, self.task, claimer='manual:' + OWNER))
        self.clock.return_value += self.driver.CADENCE_SECONDS
        expiry = self.plugin.db.get_run(self.conn, self.run_id).claim_expires
        self.assertLess(self.clock.return_value, expiry)
        delivery = self.reg.delivery
        service = delivery._held_service_accessor(BOARD)
        inspect = service.inspect_task_for_heartbeat
        completed = []

        def finish(ctx, *, summary):
            result = inspect(ctx, summary=summary)
            completed.append((result.scope.task_id, result.scope.manual_run_id))
            delivery._clock = lambda: None if offset is None else expiry + offset
            if fail:
                raise sqlite3.OperationalError('inspection failed')
            return result

        with patch.object(service, 'inspect_task_for_heartbeat', finish):
            self.scan()
        self.assertEqual(completed, [(self.task, self.run_id)])
        self.assertEqual(self.errors, [])
        self.assertEqual([a['session_key'] for a in self.attempts], [self.key])
        prompt = self.turns[0][2]
        slot = (OWNER, self.raw, BOARD, TENANT, self.task, self.run_id)
        if offset is None:
            self.assertEqual((prompt, list(delivery._inspection_slots), self.inspections), ('', [], []))
        else:
            self.assertEqual(self.inspections, [(self.raw, self.key, BOARD, self.task, self.run_id, 'running')])
            self.assertEqual(('Continue only' in prompt, 'Read-only' in prompt, list(delivery._inspection_slots)),
                             (offset < 0, offset >= 0, [slot] if offset < 0 and not fail else []))

    def test_inspection_before_expiry(self):
        self.check_inspection_clock(-1)

    def test_inspection_at_expiry(self):
        self.check_inspection_clock(0)

    def test_inspection_after_expiry(self):
        self.check_inspection_clock(1)

    def test_inspection_clock_failure(self):
        self.check_inspection_clock(None)

    def test_inspection_error_at_expiry(self):
        self.check_inspection_clock(0, fail=True)

    def test_inspection_error_before_expiry(self):
        self.check_inspection_clock(-1, fail=True)

    def test_claimant_without_dm(self):
        self.setup_claim()
        self.stale()

    def test_claimant_ignores_dm(self):
        self.setup_claim(configured=True)
        self.stale()

    def test_new_before_dispatch(self):
        self.setup_claim()
        self.queued = lambda: self.store.reset_session(self.key)
        self.stale(accepted=False)
        self.assertNotEqual(self.turns[0][0], self.raw)
        self.assertNotIn(self.task, self.attempts[0]['content'])

    def test_no_replay_on_uncertain_submission(self):
        self.setup_claim()
        self.uncertain = True
        self.stale(accepted=False)

    def test_other_key_same_raw(self):
        self.setup_claim()
        self.wrong_key = True
        self.stale(accepted=False)

    def test_held_unrenewed_claim(self):
        self.env._create_profile('default', orchestrator_profile=OWNER)
        self.check_unrenewed_claim(configured=True)
        self.assertIn(BOARD, self.engine.held_boards)

    def test_unrenewed_claim(self):
        self.check_unrenewed_claim(configured=False)

    def check_unrenewed_claim(self, configured):
        self.setup_claim(configured=configured)
        run = self.plugin.db.get_run(self.conn, self.run_id)
        self.assertEqual(run.claim_expires, run.started_at + self.driver.card_predicate.STALE_THRESHOLD_SECONDS)
        for tick in (1, 2):
            self.clock.return_value = run.started_at + tick * self.driver.CADENCE_SECONDS
            self.scan()
        self.assertGreater(self.clock.return_value, run.claim_expires)
        if self.errors:
            raise self.errors[0]
        self.assertEqual([a.get('session_key') for a in self.attempts], [self.key])
        self.assertEqual(self.inspections, [(self.raw, self.key, BOARD, self.task, self.run_id, 'running')])
        self.assertIn('Read-only', self.turns[0][2])
        self.assertNotIn('Continue only', self.turns[0][2])
        self.assertFalse(self.reg.delivery._inspection_slots)
        self.assertEqual(self.plugin.db.get_run(self.conn, self.run_id).claim_expires, run.claim_expires)
        self.assertEqual(self.plugin.db.get_task(self.conn, self.task).claim_expires, run.claim_expires)

    def test_hold_before_dispatch(self):
        self.setup_claim()
        self.queued = lambda: self.plugin.db.add_comment(self.conn, self.task, OWNER,
                                                         f'[manual-wait run={self.run_id} hold] waiting')
        self.stale(accepted=False)

    def test_progress_before_dispatch(self):
        self.setup_claim()
        self.queued = lambda: self.plugin.db.add_comment(self.conn, self.task, OWNER,
                                                         f'[manual-progress run={self.run_id}] finished tests')
        self.stale(accepted=False)

    def test_resume_before_dispatch(self):
        from dataclasses import replace
        from gateway import session_context
        self.setup_claim()
        source = replace(self.source, chat_id='D00000003')
        entry = self.store.get_or_create_session(source)
        self.assertNotEqual(entry.session_key, self.key)
        def resume():
            self.action('pause', run_id=self.run_id)
            tokens = session_context.set_session_vars(platform='slack', chat_id=source.chat_id, profile=OWNER,
                                                      session_key=entry.session_key, session_id=entry.session_id)
            try:
                self.new_run = self.action('resume')['run_id']
            finally:
                session_context.clear_session_vars(tokens)
            self.assertNotEqual(self.new_run, self.run_id)
        self.queued = resume
        self.stale(accepted=False)
        self.run_id = self.new_run
        self.key, self.raw = entry.session_key, entry.session_id
        self.attempts.clear()
        self.turns.clear()
        self.queued = lambda: None
        self.stale()

    def test_inconsistent_claim(self):
        self.setup_claim()
        def binding():
            return self.reg.delivery._claim_session(BOARD, TENANT, self.task, self.run_id, OWNER)
        self.assertEqual(binding(), (self.key, self.raw, 'slack'))
        for field, value in [('worker_pid', 123), ('claim_expires', fixtures.BASE_TS + 1),
                             ('metadata', '{'), ('metadata', '{}'),
                             ('metadata', json.dumps({'manual_session': [self.key, self.raw, 'other']}))]:
            with self.subTest(field=field, value=value):
                original = self.conn.execute(f'SELECT {field} FROM task_runs WHERE id=?', (self.run_id,)).fetchone()[0]
                self.conn.execute(f'UPDATE task_runs SET {field}=? WHERE id=?', (value, self.run_id))
                self.conn.commit()
                self.assertIsNone(binding())
                self.conn.execute(f'UPDATE task_runs SET {field}=? WHERE id=?', (original, self.run_id))
                self.conn.commit()
        self.assertEqual(binding(), (self.key, self.raw, 'slack'))

    def test_displaced_binding_before_dispatch(self):
        self.setup_claim()
        def displace():
            self.conn.execute('UPDATE task_runs SET metadata=? WHERE id=?',
                              (json.dumps({'manual_session': [self.key, 'replacement', 'slack']}), self.run_id))
            self.conn.commit()
        self.queued = displace
        self.stale(accepted=False)
