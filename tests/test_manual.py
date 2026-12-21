import fcntl
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from hermes_cli import kanban_db as db
from hermes_cli.kanban_db_connect import connect_closing
from hermes_cli.profiles import current_profile_name
from importlib.util import module_from_spec, spec_from_file_location

spec = spec_from_file_location('manual', Path(__file__).resolve().parents[1] / '__init__.py')
manual = module_from_spec(spec)
spec.loader.exec_module(manual)

class Board(unittest.TestCase):
    def setUp(self):
        config = {'kanban': {'dispatch_in_gateway': False, 'reconcile_orphans': False}}
        self.enterContext(patch.object(manual, 'load_config_readonly', return_value=config))
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, HERMES_KANBAN_HOME=temp))
        for key in ('HERMES_KANBAN_DB','HERMES_KANBAN_TASK','HERMES_KANBAN_BOARD'):
            os.environ.pop(key, None)
        self.assertTrue(db.kanban_db_path('personal').is_relative_to(Path(temp)))
        db.create_board('personal')
        self.conn = self.enterContext(connect_closing(board='personal'))
        self.owner = current_profile_name('')
        self.t = db.create_task(self.conn, title='manual', assignee=self.owner,tenant='personal',board='personal')
        self.tools = {}
        manual.register(self)

    def register_tool(self, **kw):
        self.tools[kw['name']] = kw['handler']

    def act(self, verb, **kw):
        return json.loads(self.tools['kanban_'+verb](dict(board='personal',task_id=self.t,**kw)))

    def task(self):
        return db.get_task(self.conn,self.t)

    def test_cycle(self):
        r=self.act('start')['run_id']
        self.assertIsNone(self.task().worker_pid)
        self.assertEqual(self.task().status,'running')
        self.assertFalse(self.act('start')['ok'])
        self.assertEqual(self.act('pause',run_id=r)['status'],'scheduled')
        self.assertIsNone(self.task().scheduled_until)
        s=self.act('resume')['run_id']
        self.assertNotEqual(s,r)
        self.assertFalse(self.act('finish',run_id=r,summary='old')['ok'])
        self.assertEqual(self.act('finish',run_id=s,summary='Verified checks')['status'],'done')
        self.assertEqual(self.task().result,'Verified checks')
        self.assertEqual(len(db.list_runs(self.conn,self.t)),2)

    def test_dispatch_enabled(self):
        with patch.object(manual, 'load_config_readonly', return_value={'kanban': {'dispatch_in_gateway': True, 'reconcile_orphans': False}}):
            self.assertFalse(self.act('start')['ok'])
        self.assertEqual(self.task().status, 'ready')

    def test_expired_without_dispatch(self):
        r = self.act('start')['run_id']
        with patch('time.time', return_value=self.task().claim_expires + 3600):
            self.assertEqual(self.task().status, 'running')
            self.assertTrue(self.act('pause', run_id=r)['ok'])

    def test_finish_preserves_links_and_unicode(self):
        r = self.act('start')['run_id']
        text = ('確認済み。owner/repo#123 参考: https://github.com/example/repo/pull/123 '
                '[details](https://example.org/Ａ?x=a%20b&y=2#notes) [relative](/x) example.com/path')
        result = self.act('finish', run_id=r, summary=text)
        self.assertTrue(result['ok'], result)
        self.assertEqual(self.task().result, text)
        self.assertEqual(db.list_runs(self.conn, self.t)[0].summary, text)

    def test_reference_link_cannot_satisfy_publication_contract(self):
        self.t = db.create_task(self.conn, title='publication', assignee=self.owner,
                                board='personal', tenant='personal', completion_contract='example/repo')
        r = self.act('start')['run_id']
        result = self.act('finish', run_id=r, summary='Reference: https://github.com/example/repo/pull/123')
        self.assertIn('Publication contract', result['error'])
        self.assertEqual(self.task().status, 'running')

    def test_lock(self):
        with (db.kanban_home()/'kanban'/'.dispatcher.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            self.assertFalse(self.act('start')['ok'])
            self.assertEqual(self.task().status,'ready')

    def test_owner(self):
        db.assign_task(self.conn,self.t,'other')
        self.assertFalse(self.act('start')['ok'])
        self.assertEqual(self.task().status,'ready')

    def test_contract(self):
        db.claim_task(self.conn,self.t,claimer='external')
        self.assertFalse(self.act('pause',run_id=self.task().current_run_id)['ok'])
        self.assertEqual(self.task().status,'running')

    def test_evidence(self):
        r=self.act('start')['run_id']
        for text in ('', '   ', 'bad\x00text', '確認\u00a0済み', 'SCHEDULED_UNTIL=2099-01-01',
                     'https://example.org/ Ｓｃｈｅｄｕｌｅｄ＿Ｕｎｔｉｌ=2099-01-01'):
            self.assertFalse(self.act('finish',run_id=r,summary=text)['ok'])
        self.assertEqual(self.task().status,'running')

    def test_children(self):
        r=self.act('start')['run_id']
        child=db.create_task(self.conn,title='child',parents=[self.t],board='personal')
        self.assertFalse(self.act('finish',run_id=r,summary='evidence')['ok'])
        self.assertEqual(db.get_task(self.conn,child).status,'todo')
