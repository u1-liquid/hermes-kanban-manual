import atexit
import contextlib
import errno
import fcntl
import ipaddress
import json
import os
import socket
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

# Deny nonlocal socket connections and all external DNS from before the first Hermes import
# through discovery, execution, and teardown while preserving local event-loop sockets.
_ORIG_SOCKET_CONNECT = socket.socket.connect
_ORIG_SOCKET_CONNECT_EX = socket.socket.connect_ex
_ORIG_SOCKET_SENDTO = socket.socket.sendto
_ORIG_SOCKET_SENDMSG = getattr(socket.socket, "sendmsg", None)
_ORIG_CREATE_CONNECTION = socket.create_connection
_ORIG_GETADDRINFO = socket.getaddrinfo
_LOCAL_UNIX_ROOTS = tuple(
    os.path.realpath(p)
    for p in (
        os.environ.get("TMPDIR"),
        os.environ.get("HERMES_RUNTIME_DIR"),
        os.environ.get("HERMES_HOME"),
        os.environ.get("HOME"),
        tempfile.gettempdir(),
    )
    if p
)


def _is_loopback_ip(host) -> bool:
    if not isinstance(host, str) or not host:
        return False
    candidate = host.split("%", 1)[0]
    try:
        return ipaddress.ip_address(candidate).is_loopback
    except ValueError:
        return False


def _assert_local_socket_target(family, address) -> None:
    if family in (socket.AF_INET, socket.AF_INET6):
        if isinstance(address, tuple) and address and _is_loopback_ip(address[0]):
            return
        raise OSError(errno.EACCES, f"Nonlocal socket access denied in offline tests: {address!r}")
    if family == getattr(socket, "AF_UNIX", None):
        if address in (None, "", b""):
            return
        if isinstance(address, bytes):
            if address.startswith(b"\x00"):
                raise OSError(errno.EACCES, "Abstract Unix socket access denied in offline tests")
            path = os.fsdecode(address)
        elif isinstance(address, str):
            if address.startswith("\x00"):
                raise OSError(errno.EACCES, "Abstract Unix socket access denied in offline tests")
            path = address
        else:
            raise OSError(errno.EACCES, f"Unsupported Unix socket target denied: {address!r}")
        resolved = os.path.realpath(path)
        if any(resolved == root or resolved.startswith(root + os.sep) for root in _LOCAL_UNIX_ROOTS):
            return
        raise OSError(errno.EACCES, f"Non-isolated Unix socket access denied in offline tests: {address!r}")
    raise OSError(errno.EACCES, f"Nonlocal socket family denied in offline tests: {family!r} {address!r}")


def _guarded_connect(self, address):
    _assert_local_socket_target(self.family, address)
    return _ORIG_SOCKET_CONNECT(self, address)


def _guarded_connect_ex(self, address):
    _assert_local_socket_target(self.family, address)
    return _ORIG_SOCKET_CONNECT_EX(self, address)


def _guarded_sendto(self, data, *args):
    if args:
        _assert_local_socket_target(self.family, args[-1])
    return _ORIG_SOCKET_SENDTO(self, data, *args)


def _guarded_sendmsg(self, buffers, ancdata=(), flags=0, address=None):
    if address is not None:
        _assert_local_socket_target(self.family, address)
    return _ORIG_SOCKET_SENDMSG(self, buffers, ancdata, flags, address)


def _guarded_create_connection(address, *args, **kwargs):
    if not (isinstance(address, tuple) and address and _is_loopback_ip(address[0])):
        raise OSError(errno.EACCES, f"Nonlocal create_connection denied in offline tests: {address!r}")
    return _ORIG_CREATE_CONNECTION(address, *args, **kwargs)


def _guarded_getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):
    if _is_loopback_ip(host):
        return _ORIG_GETADDRINFO(host, port, family, type, proto, flags | socket.AI_NUMERICHOST)
    raise OSError(errno.EACCES, f"DNS lookup denied in offline tests: {host!r}")


def _deny_dns(*args, **kwargs):
    raise OSError(errno.EACCES, f"DNS lookup denied in offline tests: {args!r}")


_NETWORK_GUARD_PATCHERS = [
    patch.object(socket, "getaddrinfo", _guarded_getaddrinfo),
    patch.object(socket, "gethostbyname", _deny_dns),
    patch.object(socket, "gethostbyname_ex", _deny_dns),
    patch.object(socket, "gethostbyaddr", _deny_dns),
    patch.object(socket, "getnameinfo", _deny_dns),
    patch.object(socket, "getfqdn", _deny_dns),
    patch.object(socket, "create_connection", _guarded_create_connection),
    patch.object(socket.socket, "connect", _guarded_connect),
    patch.object(socket.socket, "connect_ex", _guarded_connect_ex),
    patch.object(socket.socket, "sendto", _guarded_sendto),
]
if _ORIG_SOCKET_SENDMSG is not None:
    _NETWORK_GUARD_PATCHERS.append(patch.object(socket.socket, "sendmsg", _guarded_sendmsg))
for _p in _NETWORK_GUARD_PATCHERS:
    _p.start()


def _stop_network_guards() -> None:
    for _patcher in reversed(_NETWORK_GUARD_PATCHERS):
        with contextlib.suppress(RuntimeError):
            _patcher.stop()


atexit.register(_stop_network_guards)

import sys
from importlib.util import module_from_spec, spec_from_file_location
from hermes_cli import kanban_db as db
from hermes_cli.kanban_db_connect import connect_closing
from hermes_cli.profiles import current_profile_name

REPO_ROOT = Path(__file__).resolve().parents[1]
spec = spec_from_file_location('manual', REPO_ROOT / '__init__.py')
manual = module_from_spec(spec)
sys.modules['manual'] = manual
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

    def test_h1_tools_registered_and_legacy_watcher_retired(self):
        for name in (
            'kanban_start', 'kanban_pause', 'kanban_resume', 'kanban_finish',
            'kanban_handoff', 'kanban_ack', 'kanban_progress', 'kanban_manual_heartbeat',
        ):
            self.assertIn(name, self.tools)
        self.assertNotIn('kanban_heartbeat', self.tools)
        self.assertFalse(hasattr(manual, '_ManualWatchdog'))
        self.assertFalse(hasattr(manual, '_WatchBinding'))
        started = self.act('start')
        self.assertTrue(started['ok'])
        self.assertNotIn('watchdog', started)
        unbound = json.loads(
            self.tools['kanban_progress'](
                {'board': 'personal', 'task_id': self.t, 'run_id': started['run_id'], 'evidence': 'check'}
            )
        )
        self.assertIs(unbound['ok'], False)
        self.assertEqual(unbound['code'], 'unqualified_binding')


class NetworkGuardTests(unittest.TestCase):
    def test_network_and_dns_guards_deny_nonlocal(self):
        with self.assertRaises(OSError):
            socket.getaddrinfo("example.com", 443)
        with self.assertRaises(OSError):
            socket.gethostbyname("example.com")
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            with self.assertRaises(OSError):
                s.connect(("93.184.216.34", 443))
        finally:
            s.close()
