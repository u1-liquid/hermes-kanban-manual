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


class ReadmePrerequisitesMappingTests(unittest.TestCase):
    def test_readme_prerequisites_map_to_detectors(self):
        """Static verification that README prerequisites 1-9 map per row to real named detectors and separate satisfied behavior from activation/trial gates."""
        import ast
        import re

        readme_text = (REPO_ROOT / "README.md").read_text(encoding="utf-8")

        # Manual-control lock text in Setup and Legacy Watcher Retirement must stay preserved.
        self.assertIn(
            "The plugin refuses writes while the dispatcher lock is held.",
            readme_text,
        )
        self.assertIn(
            "`dispatch_in_gateway: false`, `reconcile_orphans: false`, and `.dispatcher.lock`) remain enforced before claiming.",
            readme_text,
        )

        # Legacy unwired heading must be replaced.
        self.assertNotIn("Residual Host Prerequisites (Not Wired Here)", readme_text)

        # Locate the Host Prerequisites section and parse numbered rows 1..9 strictly inside it.
        section_match = re.search(
            r"^### Host Adapter Prerequisites[^\n]*\n(.*?)(?=^### |^## |\Z)",
            readme_text,
            flags=re.MULTILINE | re.DOTALL,
        )
        self.assertIsNotNone(
            section_match,
            "Expected a '### Host Adapter Prerequisites...' section in README.md",
        )
        prereq_section = section_match.group(1)

        row_matches = list(
            re.finditer(
                r"^(\d+)\.\s+(.*?)(?=^\d+\.\s+|\Z)",
                prereq_section,
                flags=re.MULTILINE | re.DOTALL,
            )
        )
        row_numbers = [int(m.group(1)) for m in row_matches]
        self.assertEqual(
            row_numbers,
            list(range(1, 10)),
            f"Expected numbered prerequisites 1..9 in order, got {row_numbers}",
        )
        rows = {int(m.group(1)): m.group(2).strip() for m in row_matches}

        # Cache AST-verified unittest.TestCase test_* methods per test file.
        methods_cache: dict[str, set[str]] = {}

        def _test_methods_in(rel_path: str) -> set[str]:
            if rel_path not in methods_cache:
                target = REPO_ROOT / rel_path
                self.assertTrue(
                    target.is_file(),
                    f"Referenced detector file does not exist: {rel_path}",
                )
                tree = ast.parse(target.read_text(encoding="utf-8"), filename=str(target))
                found: set[str] = set()
                for node in tree.body:
                    if isinstance(node, ast.ClassDef):
                        for item in node.body:
                            if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)) and item.name.startswith("test_"):
                                found.add(item.name)
                methods_cache[rel_path] = found
            return methods_cache[rel_path]

        detector_ref_re = re.compile(r"`(tests/[A-Za-z0-9_./-]+\.py)::(test_[A-Za-z0-9_]+)`")
        row_detectors: dict[int, set[tuple[str, str]]] = {}

        for idx in range(1, 10):
            row_text = rows[idx]
            refs = set(detector_ref_re.findall(row_text))
            self.assertTrue(
                refs,
                f"Prerequisite {idx} must cite at least one `tests/...py::test_...` detector",
            )
            for rel_path, test_name in refs:
                defined = _test_methods_in(rel_path)
                self.assertIn(
                    test_name,
                    defined,
                    f"Prerequisite {idx} cites missing detector {rel_path}::{test_name}",
                )
            row_detectors[idx] = refs

            # Every row must explicitly distinguish satisfied isolated verification vs activation/trial gates.
            self.assertRegex(
                row_text,
                r"\*\*Satisfied \(isolated\)\*\*:",
                f"Prerequisite {idx} must explicitly state '**Satisfied (isolated)**:'",
            )
            self.assertRegex(
                row_text,
                r"\*\*Activation / trial gate\*\*:",
                f"Prerequisite {idx} must explicitly state '**Activation / trial gate**:'",
            )

        # Per-row required detector mappings (verified per row, not globally).
        required_per_row: dict[int, set[tuple[str, str]]] = {
            1: {
                ("tests/host/test_host_store.py", "test_board_leaf_0700_files_0600_under_umask_0002"),
                ("tests/host/test_host_store.py", "test_wal_and_shm_sidecars_and_wal_mode_db_refused_without_switching"),
                ("tests/host/test_host_store.py", "test_sqlite_pragmas_readbacks_and_diagnostics"),
                ("tests/host/test_host_store.py", "test_archive_tombstone_recreate_hard_delete_and_identity_checks"),
                ("tests/host/test_host_store.py", "test_tick_board_json_created_at_change_raises_board_archived_or_replaced"),
                ("tests/host/test_host_store.py", "test_schema_bootstrap_and_mismatch_refusals_never_self_heal"),
                ("tests/host/test_host_store.py", "test_storage_env_override_and_default_root_refusals"),
                ("tests/host/test_host_store.py", "test_sqlite_handoff_store_thread_safe"),
                ("tests/host/test_host_board.py", "test_hsc_n1_single_chmod_family_call_in_plugin_modules"),
                ("tests/host/test_host_board.py", "test_hsc_n1_umask_0277_runner_lock_fails_closed_zero_fd_leak"),
                ("tests/host/test_host_local_receipt.py", "test_s6b_e_board_deliveries_cap_drops_oldest_and_logs_count"),
                ("tests/host/test_host_local_receipt.py", "test_s6br_n3_genuine_held_board_preserves_cap_plus_k_and_caps_after_release"),
            },
            2: {
                ("tests/host/test_host_board.py", "test_snapshot_is_read_only_and_byte_stable"),
                ("tests/host/test_host_board.py", "test_snapshot_lossy_text_factory_and_board_replaced_inode_check"),
                ("tests/host/test_host_board.py", "test_revalidator_same_code_and_worker_pid_claim_backstop"),
                ("tests/host/test_host_board.py", "test_dispatcher_guard_two_parts_and_f1_truthiness"),
                ("tests/host/test_host_board.py", "test_dispatcher_guard_exact_reason_labels_and_single_source"),
                ("tests/host/test_host_board.py", "test_guard_never_touches_native_dispatch_locks"),
                ("tests/host/test_host_board.py", "test_runner_lock_contention_and_atomic_runner_json_compatible_with_host_store"),
                ("tests/host/test_host_board.py", "test_assignee_gate_reuses_native_gate_fail_closed"),
                ("tests/host/test_host_driver.py", "test_assignee_gate_built_only_after_dispatcher_guard_passes"),
            },
            3: {
                ("tests/host/test_host_policy.py", "test_principal_from_profile_home_not_env_pin"),
                ("tests/host/test_host_policy.py", "test_policy_absent_keeps_unqualified_binding"),
                ("tests/host/test_host_policy.py", "test_scope_requires_owner_served_and_ambient_owner"),
                ("tests/host/test_host_policy.py", "test_host_policy_compat_detectors_and_static_hygiene"),
                ("tests/host/test_host_driver.py", "test_e_s6_3_register_defers_served_check_with_present_stale_record"),
                ("tests/host/test_host_driver.py", "test_s6b_a_production_register_tool_binding_and_negative_controls"),
                ("tests/host/test_host_driver.py", "test_s6b_c_cross_board_isolation_via_register"),
                ("tests/host/test_host_local_receipt.py", "test_prechecks_all_refuse_proven_non_send_zero_inject_calls"),
            },
            4: {
                ("tests/host/test_host_local_receipt.py", "test_s6b_b_e2e_heartbeat_via_registered_handler_and_cross_board_slot_isolation"),
                ("tests/host/test_host_driver.py", "test_s6b_offline_h1_runtime_scoped_service_and_inspection_seam"),
                ("tests/host/test_host_driver.py", "test_s6b_a_production_register_tool_binding_and_negative_controls"),
            },
            5: {
                ("tests/host/test_host_policy.py", "test_resolver_base_override_precedence_fails_closed"),
                ("tests/host/test_host_orchestrator_source.py", "test_root_config_source_per_tick_without_reload"),
                ("tests/host/test_host_orchestrator_source.py", "test_root_config_read_failure_fails_closed"),
                ("tests/host/test_host_orchestrator_source.py", "test_root_source_ignores_ambient_and_nonroot_entries"),
                ("tests/host/test_host_orchestrator_source.py", "test_orchestrator_source_compat_detectors_and_ast_hygiene"),
                ("tests/host/test_host_orchestrator_source.py", "test_s7_p1_controls_absent_valid_and_non_null_non_mapping"),
                ("tests/host/test_host_orchestrator_source.py", "test_s7_p1_settings_null_preserves_input_and_refuses_whole_section"),
                ("tests/host/test_host_orchestrator_source.py", "test_s7_p1_boards_null_preserves_input_and_refuses_whole_section"),
                ("tests/host/test_host_driver.py", "test_e4a3_recipient_board_with_unset_base_still_delivers_h1"),
                ("tests/test_host_delivery_codec_offline.py", "test_stale_and_h1_canonical_loc_and_receipt_are_target_bound"),
                ("tests/test_host_delivery_codec_offline.py", "test_one_line_payload_format_and_strict_exact_line_parse"),
                ("tests/test_host_delivery_codec_offline.py", "test_receipt_line_verification_accepts_only_single_exact_match"),
                ("tests/test_host_delivery_codec_offline.py", "test_redaction_identity_for_payloads_and_receipt_lines"),
                ("tests/host/test_host_local_receipt.py", "test_stale_card_one_verified_check_to_orchestrator_via_inject"),
                ("tests/host/test_host_local_receipt.py", "test_stale_payload_records_orchestrator_and_source"),
                ("tests/host/test_host_local_receipt.py", "test_inject_false_is_transient_proven_non_send"),
                ("tests/host/test_host_local_receipt.py", "test_boot_window_inject_unavailable_is_transient_and_ledger_stays_enabled"),
                ("tests/host/test_host_local_receipt.py", "test_self_receipt_requires_reply_line"),
                ("tests/host/test_host_local_receipt.py", "test_orchestrator_changed_at_revalidation_is_proven_non_send"),
                ("tests/host/test_host_local_receipt.py", "test_h1_reminder_delivered_by_recipient_instance"),
                ("tests/host/test_host_local_receipt.py", "test_h1_recipient_not_served_zero_attempts_zero_inject_calls"),
                ("tests/host/test_host_local_receipt.py", "test_cross_instance_isolation"),
                ("tests/host/test_host_local_receipt.py", "test_unmapped_or_not_served_orchestrator_zero_inject_calls"),
                ("tests/host/test_host_local_receipt.py", "test_e_s6_2_stop_precheck_h1_and_stale"),
                ("tests/host/test_host_local_receipt.py", "test_s7_p5_registered_unacked_handoff_due_scan_reaches_recipient"),
                ("tests/host/test_host_local_receipt.py", "test_s7_p5_controls_settled_positive_and_ack_suppression"),
                ("tests/host/test_host_local_receipt.py", "test_s7_p5_fences_genuine_in_flight_unknown_cap_and_cooldown"),
                ("tests/host/test_host_local_receipt.py", "test_s7_p5_registered_initial_receipt_state_replay_and_due_dispatch"),
                ("tests/host/test_host_local_receipt.py", "test_s7_p5_registered_late_settlement_already_resolved_and_ack_suppresses_due"),
            },
            6: {
                ("tests/test_host_cadence_offline.py", "test_immediate_first_tick_and_600s_alignment_without_catchup"),
                ("tests/test_host_cadence_offline.py", "test_no_overlap_slow_tick_skips_and_logs"),
                ("tests/test_host_cadence_offline.py", "test_skip_on_scope_false_paused_and_disconnected_with_logged_reasons"),
                ("tests/test_host_cadence_offline.py", "test_context_propagation_into_to_thread_sees_owner_scope"),
                ("tests/test_host_cadence_offline.py", "test_cancellation_sets_fence_and_drains_once_idempotent"),
                ("tests/test_driver_seams_offline.py", "test_scan_renews_lease_below_threshold_before_reserve"),
                ("tests/test_driver_seams_offline.py", "test_scan_stops_on_lease_lost_and_defers_remaining_cards"),
                ("tests/host/test_host_driver.py", "test_connect_spawns_single_driver_and_unload_quiesces"),
                ("tests/host/test_host_driver.py", "test_register_without_self_delivery_registers_no_driver"),
                ("tests/host/test_host_driver.py", "test_factory_requires_owner_scope_at_connect"),
                ("tests/host/test_host_driver.py", "test_f1_init_no_bare_watchdog_import"),
                ("tests/host/test_host_driver.py", "test_inprocess_reload_waits_for_drain_without_replay"),
                ("tests/host/test_host_driver.py", "test_kill_mid_send_reconciles_unknown_after_lease_expiry"),
                ("tests/host/test_host_driver.py", "test_orchestrator_change_hands_over_without_replay"),
                ("tests/host/test_host_driver.py", "test_deferred_drain_uses_actual_quiesce_time"),
                ("tests/host/test_host_driver.py", "test_unload_fences_inflight_tick_across_boards"),
                ("tests/host/test_host_driver.py", "test_s5b3_n3_r1a_race_returns_engine_stopped_without_error_log"),
                ("tests/host/test_host_driver.py", "test_e_s6_1_item_6_wire_host_driver_wires_delivery_hooks_and_scan_status_deliveries"),
                ("tests/host/test_host_local_receipt.py", "test_s6br3_n3_deferred_unload_keeps_held_diagnostics_until_actual_release"),
            },
            7: {
                ("tests/test_h1_seams_offline.py", "test_seed_task_unchanged"),
                ("tests/test_h1_seams_offline.py", "test_sync_task_state_inserts_then_upserts_same_run_preserving_progress"),
                ("tests/test_h1_seams_offline.py", "test_sync_task_state_run_change_resets_per_run_fields_keeps_seq_monotonic"),
                ("tests/test_h1_seams_offline.py", "test_sync_task_state_replaces_principals_atomically"),
                ("tests/test_h1_seams_offline.py", "test_sync_task_state_owner_change_yields_owner_mismatch_for_old_owner"),
                ("tests/test_h1_seams_offline.py", "test_sync_task_state_persona_conflict_leaves_tables_unchanged"),
                ("tests/test_driver_seams_offline.py", "test_list_task_states_is_read_only"),
                ("tests/host/test_host_driver.py", "test_task_state_projection_running_and_left_running"),
                ("tests/host/test_host_driver.py", "test_s6b_d_tool_handler_syncs_task_state_on_unheld_board"),
                ("tests/host/test_host_driver.py", "test_sync_task_state_persona_collision_is_per_card_refusal"),
                ("tests/host/test_host_driver.py", "test_e4a3_recipient_board_with_unset_base_still_delivers_h1"),
            },
            8: {
                ("tests/host/test_host_policy.py", "test_principal_from_profile_home_not_env_pin"),
                ("tests/host/test_host_policy.py", "test_policy_absent_keeps_unqualified_binding"),
                ("tests/host/test_host_driver.py", "test_s6b_a_production_register_tool_binding_and_negative_controls"),
            },
            9: {
                ("tests/test_h1_seams_offline.py", "test_reminder_recipient_filter_admits_only_own_handoffs"),
                ("tests/test_h1_seams_offline.py", "test_reminder_recipient_none_is_s1_behaviour"),
                ("tests/test_h1_seams_offline.py", "test_prior_attempt_read_error_is_labelled_and_not_sent"),
                ("tests/test_h1_seams_offline.py", "test_h1_only_scan_without_ledger_or_runner_lock"),
                ("tests/test_driver_seams_offline.py", "test_list_pending_sent_handoffs_is_grant_checked_read_only"),
                ("tests/host/test_host_driver.py", "test_host_h1_runtime_resolve_principal_is_card_scoped"),
                ("tests/host/test_host_driver.py", "test_held_slug_runs_scan_once_only_and_unheld_recipient_slug_runs_scan_h1_once_only"),
                ("tests/host/test_host_driver.py", "test_e4a3_recipient_board_with_unset_base_still_delivers_h1"),
                ("tests/host/test_host_driver.py", "test_scan_status_json_written_per_held_board"),
                ("tests/host/test_host_local_receipt.py", "test_h1_reminder_delivered_by_recipient_instance"),
                ("tests/host/test_host_local_receipt.py", "test_h1_recipient_not_served_zero_attempts_zero_inject_calls"),
                ("tests/host/test_host_local_receipt.py", "test_s7_p5_registered_unacked_handoff_due_scan_reaches_recipient"),
                ("tests/host/test_host_local_receipt.py", "test_s7_p5_controls_settled_positive_and_ack_suppression"),
                ("tests/host/test_host_local_receipt.py", "test_s7_p5_fences_genuine_in_flight_unknown_cap_and_cooldown"),
                ("tests/host/test_host_local_receipt.py", "test_s7_p5_registered_initial_receipt_state_replay_and_due_dispatch"),
                ("tests/host/test_host_local_receipt.py", "test_s7_p5_registered_late_settlement_already_resolved_and_ack_suppresses_due"),
                ("tests/test_integration_offline.py", "test_08_creation_post_commit_recording_errors_already_resolved_and_no_authority"),
            },
        }

        for idx, expected_refs in required_per_row.items():
            with self.subTest(row=idx, check="required_detectors"):
                missing = expected_refs - row_detectors[idx]
                self.assertFalse(
                    missing,
                    f"Prerequisite {idx} missing required detector mappings: {sorted(missing)}",
                )

        def _prose_without_links(text: str) -> str:
            # Exclude detector-link lists, inline detector refs, markdown links, and bare URLs.
            stripped = re.sub(
                r"^[ \t]*-\s+\*\*Satisfied \(isolated\)\*\*:[^\n]*(?:\n|$)",
                "",
                text,
                flags=re.MULTILINE,
            )
            stripped = detector_ref_re.sub("", stripped)
            stripped = re.sub(r"\[[^\]]*\]\([^)]+\)", "", stripped)
            stripped = re.sub(r"<?https?://\S+>?", "", stripped)
            return stripped

        # Bounded same-sentence spans (avoid splitting on dots inside identifiers/filenames like scan-status.json).
        sent = r"(?:(?!\.(?:\s|$))[^\n])*"
        reg_span = r"(?:(?!\.(?:\s|$)|\bordinary\s+`?OfflineHandoffService\b)[^\n])*"
        ord_span = r"(?:(?!\.(?:\s|$)|\bregistered\s+(?:host\s+)?`?kanban_handoff`?|\bwithout\b)[^\n])*"
        registered_admission_re = (
            rf"(?i)\bregistered\b{reg_span}`?kanban_handoff`?{reg_span}"
            rf"(?:\badmission(?:\s+transaction)?\b{reg_span}`?#1`?{reg_span}`?failed`?\s*/\s*`?route_unavailable`?{reg_span}`?resolved_at=admitted_at`?"
            rf"|`?#1`?{reg_span}`?failed`?\s*/\s*`?route_unavailable`?{reg_span}`?resolved_at=admitted_at`?{reg_span}\badmission(?:\s+transaction)?\b)"
        )

        # Section-local checks outside numbered rows: unavailable notification routes & prerequisites intro.
        with self.subTest(section="unavailable_notification_routes"):
            unavail_match = re.search(
                r"^- \*\*Unavailable notification routes\*\*:[^\n]+",
                readme_text,
                flags=re.MULTILINE,
            )
            self.assertIsNotNone(
                unavail_match,
                "Expected '- **Unavailable notification routes**:' bullet in README.md",
            )
            unavail_text = unavail_match.group(0)
            for token in (
                'route_status="unavailable"',
                'delivery_status="unavailable"',
                "delivered=false",
                "transient=false",
                "kanban_handoff",
                "admission transaction",
                "route_unavailable",
                "resolved_at=admitted_at",
                "already_resolved",
                "OfflineHandoffService",
                "in_flight",
                "no_authority",
            ):
                self.assertIn(
                    token,
                    unavail_text,
                    f"Unavailable notification routes bullet missing {token!r}",
                )

        unavail_match_prose = re.search(
            r"^- \*\*Unavailable notification routes\*\*:[^\n]+",
            readme_text,
            flags=re.MULTILINE,
        )
        unavail_prose = _prose_without_links(unavail_match_prose.group(0)) if unavail_match_prose is not None else ""

        with self.subTest(section="unavailable_notification_routes", check="registered_attempt1_failed_at_admission"):
            self.assertRegex(
                unavail_prose,
                registered_admission_re,
                "Unavailable notification routes prose must associate registered kanban_handoff with committing attempt #1 as failed/route_unavailable (resolved_at=admitted_at) at admission",
            )

        with self.subTest(section="unavailable_notification_routes", check="ordinary_attempt1_in_flight_explicit_settlement"):
            self.assertRegex(
                unavail_prose,
                rf"(?i)\bordinary\b{ord_span}`?OfflineHandoffService(?:\.create_handoff)?`?{ord_span}"
                rf"`?#1`?{ord_span}`?in_flight`?{ord_span}"
                rf"\bexplicit\b{ord_span}`?record_attempt_result`?{ord_span}\bsettlement\b",
                "Unavailable notification routes prose must associate ordinary OfflineHandoffService with admitting #1 as in_flight followed by explicit record_attempt_result settlement",
            )

        prereq_intro = prereq_section[: row_matches[0].start()].strip()
        prereq_intro_prose = _prose_without_links(prereq_intro)

        with self.subTest(section="host_prereq_intro"):
            self.assertNotRegex(
                prereq_intro,
                r"Absent valid per-profile configuration and activation checks,\s*host mode stays fail-closed",
                "Host prerequisites intro must not conflate operational activation checks with runtime refusals",
            )
            self.assertRegex(
                prereq_intro,
                r"operational[^.\n]*(?:prerequisite|gate)[^.\n]*(?:rather than|not)[^.\n]*runtime refusal",
                "Host prerequisites intro must separate operational prerequisites from automatic runtime refusals",
            )
            self.assertIn("scan-status.json", prereq_intro)
            self.assertRegex(
                prereq_intro,
                r"scan-status\.json`?[^.\n]*only for held boards",
                "Host prerequisites intro must note scan-status.json is written to disk only for held boards",
            )

        with self.subTest(section="host_prereq_intro", check="driver_return_separate_from_held_only_disk"):
            self.assertRegex(
                prereq_intro_prose,
                rf"(?i)\bper-board\b{sent}\breturned\b{sent}\bdriver\s+result\b{sent}"
                rf"\b(?:whereas|while|separate|not)\b{sent}`?scan-status\.json`?{sent}"
                rf"\bwritten\s+to\s+disk\b{sent}\bonly\s+for\s+held\s+boards\b",
                "Host prerequisites intro prose must associate per-board outcomes returned in the driver result separately from held-only scan-status.json disk persistence",
            )

        # Row-specific semantic & negative contract checks.
        # Row 1: storage permissions/umask + recovery, archive created_at/inode residual, receiver.db & delivery retention.
        with self.subTest(row=1, check="baseline_semantics"):
            for token in (
                "DELETE",
                "umask",
                "0o400",
                "owner-only",
                "created_at",
                "receiver.db",
                "expires_at",
                "256",
                "HERMES_KANBAN_HOME",
            ):
                self.assertIn(token, rows[1], f"Prerequisite 1 missing {token!r}")

        with self.subTest(row=1, check="archive_tombstone_direction_and_dev_ino_limits"):
            self.assertIn("kanban_db_boards", rows[1])
            self.assertRegex(
                rows[1],
                r"(?i)re-?created\s+board[^.;\n]*\binherits\b[^.;\n]*tombstone",
                "Prerequisite 1 must state that a re-created board inherits the archive tombstone timestamp",
            )
            self.assertNotRegex(
                rows[1],
                r"(?i)tombstone[^.;\n]*\binherits?\b",
                "Prerequisite 1 must not invert archive tombstone timestamp inheritance",
            )
            self.assertNotRegex(
                rows[1],
                r"(?i)\binherited\s+by\b[^.;\n]*tombstone",
                "Prerequisite 1 must not invert archive tombstone timestamp inheritance",
            )
            self.assertRegex(
                rows[1],
                r"(?i)same-second[^.\n]*ambig",
                "Prerequisite 1 must document same-second created_at ambiguity",
            )
            self.assertNotIn(
                "the per-tick `(st_dev, st_ino)` check discriminates",
                rows[1],
                "Prerequisite 1 must not overstate per-tick (st_dev, st_ino) discrimination without its limits",
            )
            self.assertRegex(
                rows[1],
                r"already-open\s+`?BoardStore`?",
                "Prerequisite 1 must bound (st_dev, st_ino) checking to an already-open BoardStore",
            )
            self.assertRegex(
                rows[1],
                r"not\s+persisted\s+in\s+`?kmw_board_meta`?",
                "Prerequisite 1 must note (st_dev, st_ino) is not persisted in kmw_board_meta",
            )
            self.assertRegex(
                rows[1],
                r"reuses?\b[^.\n]*\(st_dev,\s*st_ino\)",
                "Prerequisite 1 must note filesystem (st_dev, st_ino) reuse limit",
            )

        # Row 2: guards (a)/(b), worker_pid/claim backstop, merged-config activation check, WAL read-only note; NOT unlocked .dispatcher.lock.
        with self.subTest(row=2, check="baseline_semantics"):
            self.assertNotRegex(rows[2], r"unlocked\s+`?\.dispatcher\.lock`?")
            for token in (
                "HERMES_KANBAN_TASK",
                "HERMES_KANBAN_DB",
                "HERMES_KANBAN_HOME",
                "HERMES_KANBAN_BOARD",
                "dispatch_in_gateway",
                "reconcile_orphans",
                "worker_pid",
                "HERMES_KANBAN_DISPATCH_IN_GATEWAY",
                "-wal",
                "-shm",
                "runner.lock",
            ):
                self.assertIn(token, rows[2], f"Prerequisite 2 missing {token!r}")

        # Row 3: multiplex topology, fail-closed policy & retired keys, recipient identity.
        with self.subTest(row=3, check="baseline_semantics"):
            for token in (
                "multiplex_profiles",
                "served_profiles",
                "policy_retired_key",
                "a2a",
                "HERMES_PLUGIN_HOST_PROCESS",
                "in_process",
                "h1_recipients",
            ):
                self.assertIn(token, rows[3], f"Prerequisite 3 missing {token!r}")

        # Row 4 (D-5): registered heartbeat detector (b), NEVER test-built-coordinator detector.
        with self.subTest(row=4, check="baseline_semantics"):
            self.assertNotIn(
                ("tests/host/test_host_local_receipt.py", "test_heartbeat_slot_only_when_orchestrator_is_assignee"),
                row_detectors[4],
            )
            self.assertNotIn("test_heartbeat_slot_only_when_orchestrator_is_assignee", rows[4])
            for token in ("HERMES_SESSION_ID", "900", "assignee"):
                self.assertIn(token, rows[4], f"Prerequisite 4 missing {token!r}")

        # Row 5: board-orchestrator resolver + in-process post_llm_call + recipient own H1 instance + register_hook + non-shared DM trial.
        with self.subTest(row=5, check="baseline_semantics"):
            for token in (
                "load_root_config",
                "orchestrator_profile",
                "settings.boards",
                "post_llm_call",
                "self_delivery.origin",
                "allow_gateway_injection",
                "h1_recipient_not_served",
                "register_hook",
                "non-shared DM",
            ):
                self.assertIn(token, rows[5], f"Prerequisite 5 missing {token!r}")

        with self.subTest(row=5, check="null_vs_absent_driver_vs_disk_and_operational_gates"):
            for token in (
                "settings: null",
                "boards: null",
                "read_user_config_raw",
                "orchestrator_detail",
                "scan_h1_once",
            ):
                self.assertIn(token, rows[5], f"Prerequisite 5 missing {token!r}")
            self.assertRegex(
                rows[5],
                r"(?i)absent\s+`?settings`?/`?boards`?",
                "Prerequisite 5 must distinguish absent settings/boards from explicit null",
            )
            self.assertRegex(
                rows[5],
                r"(?i)scan-status\.json`?[^.\n]*only for held boards",
                "Prerequisite 5 must distinguish driver per-board refusal result from held-only scan-status.json disk writes",
            )
            self.assertRegex(
                rows[5],
                r"(?i)independent[^.\n]*H1",
                "Prerequisite 5 must preserve independent recipient H1 scanning when orchestrator resolution fails",
            )
            self.assertRegex(
                rows[5],
                r"(?i)operational[^.\n]*(?:prerequisite|gate)[^.\n]*(?:rather than|not)[^.\n]*runtime refusal",
                "Prerequisite 5 must distinguish operational register_hook/DM framing prerequisites from automatic runtime refusals",
            )

        with self.subTest(row=5, check="registered_attempt1_zero_new_and_h1_no_source"):
            self.assertNotIn(
                "zero attempt rows",
                rows[5],
                "Prerequisite 5 must state zero new reminder attempts rather than implying empty history",
            )
            self.assertNotIn(
                "Sanitized `deliveries` records (with `target`, `source`, and no nonce/`loc`/receipt)",
                rows[5],
                "Prerequisite 5 must not claim H1 delivery records include source",
            )
            for token in (
                "zero new reminder attempts",
                "route_unavailable",
                "resolved_at=admitted_at",
            ):
                self.assertIn(token, rows[5], f"Prerequisite 5 missing {token!r}")
            self.assertRegex(
                rows[5],
                r"(?i)`?source`?\s+on\s+`?stale_card`?",
                "Prerequisite 5 must note source is present on stale_card delivery records",
            )
            self.assertRegex(
                rows[5],
                r"(?i)omit(?:ting|s)?\s+`?source`?\s+on\s+`?h1_reminder`?",
                "Prerequisite 5 must state that h1_reminder delivery records omit source",
            )
            self.assertRegex(
                rows[5],
                r"(?i)manual settlement",
                "Prerequisite 5 must separate registered handoff behavior from explicit manual settlement",
            )

        row5_prose = _prose_without_links(rows[5])

        with self.subTest(row=5, check="driver_per_board_refusal_reason_and_detail_return"):
            self.assertRegex(
                row5_prose,
                rf"(?i)\bdriver\b{sent}\bper-board\b{sent}\brefusal\b{sent}"
                rf"(?:`?reason`?{sent}`?orchestrator_detail`?|`?orchestrator_detail`?{sent}`?reason`?)"
                rf"{sent}\breturned\b{sent}\b(?:tick|driver)\s+result\b{sent}"
                rf"\bnot\s+written\s+to\b{sent}`?scan-status\.json`?",
                "Prerequisite 5 prose must associate per-board driver refusal outcomes (both reason and orchestrator_detail) with the returned tick/driver result and not written to scan-status.json",
            )

        with self.subTest(row=5, check="driver_refusal_separate_from_held_only_disk"):
            self.assertRegex(
                row5_prose,
                rf"(?i)\bdriver\b{sent}\bper-board\b{sent}\brefusal\b{sent}"
                rf"\bnot\s+written\s+to\b{sent}`?scan-status\.json`?{sent}"
                rf"`?scan-status\.json`?{sent}\bwritten\s+to\s+disk\b{sent}\bonly\s+for\s+held\s+boards\b",
                "Prerequisite 5 prose must separate per-board driver refusal return from held-only scan-status.json disk persistence",
            )

        with self.subTest(row=5, check="registered_attempt1_failed_at_admission"):
            self.assertRegex(
                row5_prose,
                registered_admission_re,
                "Prerequisite 5 prose must associate registered kanban_handoff with committing attempt #1 as failed/route_unavailable (resolved_at=admitted_at) at admission",
            )

        with self.subTest(row=5, check="ordinary_explicit_settlement_distinct_from_without_manual_settlement"):
            self.assertRegex(
                row5_prose,
                rf"(?i)\bordinary\b{ord_span}`?OfflineHandoffService`?{ord_span}\bexplicit\b{ord_span}\bsettlement\b",
                "Prerequisite 5 prose must associate ordinary OfflineHandoffService with explicit settlement (not merely 'without manual settlement')",
            )

        # Row 6: cadence, generation-checked quiesce, actual quiesce-time drain, unload fencing.
        with self.subTest(row=6, check="baseline_semantics"):
            for token in ("600", "generation-checked", "quiesce", "lease_lost", "scan_h1_once"):
                self.assertIn(token, rows[6], f"Prerequisite 6 missing {token!r}")

        # Row 7: sync_task_state & persona collision.
        with self.subTest(row=7, check="baseline_semantics"):
            for token in ("sync_task_state", "task_principals", "persona"):
                self.assertIn(token, rows[7], f"Prerequisite 7 missing {token!r}")

        # Row 8: non-null tenant requirement.
        with self.subTest(row=8, check="baseline_semantics"):
            for token in ("tenant_required", "tenant"):
                self.assertIn(token, rows[8], f"Prerequisite 8 missing {token!r}")

        # Row 9: per-task h1_runtimes, reminder_recipient, O2 label.
        with self.subTest(row=9, check="baseline_semantics"):
            for token in ("reminder_recipient", "sender_scan_state", "prior_attempt_status_unreadable"):
                self.assertIn(token, rows[9], f"Prerequisite 9 missing {token!r}")

        with self.subTest(row=9, check="registered_attempt1_ordinary_settlement_zero_new_and_held_disk"):
            self.assertNotRegex(
                rows[9],
                r"and zero attempts\)",
                "Prerequisite 9 must state zero new reminder attempts rather than implying empty history",
            )
            for token in (
                "route_unavailable",
                "resolved_at=admitted_at",
                "already_resolved",
                "no_authority",
                "record_attempt_result",
                "zero new reminder attempts",
            ):
                self.assertIn(token, rows[9], f"Prerequisite 9 missing {token!r}")
            self.assertRegex(
                rows[9],
                r"(?i)H1[^.\n]*omit\s+`?source`?",
                "Prerequisite 9 must note that H1 delivery records omit source",
            )
            self.assertRegex(
                rows[9],
                r"(?i)scan-status\.json`?[^.\n]*only for held boards",
                "Prerequisite 9 must note that scan-status.json is written to disk only for held boards",
            )

        row9_prose = _prose_without_links(rows[9])

        with self.subTest(row=9, check="registered_attempt1_failed_at_admission"):
            self.assertRegex(
                row9_prose,
                registered_admission_re,
                "Prerequisite 9 prose must associate registered kanban_handoff with committing attempt #1 as failed/route_unavailable (resolved_at=admitted_at) at admission",
            )

        with self.subTest(row=9, check="late_record_attempt_result_already_resolved"):
            self.assertRegex(
                row9_prose,
                rf"(?i)\blate\b{reg_span}`?record_attempt_result`?{reg_span}\bsettlement\b{reg_span}`?already_resolved`?",
                "Prerequisite 9 prose must associate late record_attempt_result settlement with already_resolved",
            )

        with self.subTest(row=9, check="ordinary_in_flight_explicit_settlement"):
            self.assertRegex(
                row9_prose,
                rf"(?i)\bordinary\b{ord_span}`?OfflineHandoffService`?{ord_span}`?in_flight`?{ord_span}"
                rf"\bexplicit\b{ord_span}\bsettlement\b",
                "Prerequisite 9 prose must associate ordinary OfflineHandoffService with retaining in_flight followed by explicit settlement",
            )

        # Activation host pin / requalification and Real vs Simulated vs Unexecuted Trial Gates section.
        with self.subTest(section="verification_boundaries_baseline"):
            self.assertIn("064c0c9df2d1df27a813b5978bcd11fd757dcb2d", readme_text)
            self.assertRegex(readme_text, r"requalif|rebase")

            boundary_match = re.search(
                r"^### Verification Boundaries[^\n]*\n(.*?)(?=^## |\Z)",
                readme_text,
                flags=re.MULTILINE | re.DOTALL,
            )
            self.assertIsNotNone(
                boundary_match,
                "Expected a '### Verification Boundaries...' section separating real, simulated, and unexecuted live trial checks",
            )
            boundary_section = boundary_match.group(1)
            for token in (
                "064c0c9df2d1df27a813b5978bcd11fd757dcb2d",
                "AIAgent.run_conversation",
                "127.0.0.1",
                "non-shared DM",
                "register_hook",
                "multiplex_profiles",
            ):
                self.assertIn(
                    token,
                    boundary_section,
                    f"Verification Boundaries section missing {token!r}",
                )

        with self.subTest(section="verification_boundaries_real_host"):
            boundary_match = re.search(
                r"^### Verification Boundaries[^\n]*\n(.*?)(?=^## |\Z)",
                readme_text,
                flags=re.MULTILINE | re.DOTALL,
            )
            self.assertIsNotNone(boundary_match)
            real_host_match = re.search(
                r"^- \*\*Verified against real isolated Hermes host code[^\n]+",
                boundary_match.group(1),
                flags=re.MULTILINE,
            )
            self.assertIsNotNone(
                real_host_match,
                "Expected '- **Verified against real isolated Hermes host code ...' bullet",
            )
            real_host_text = real_host_match.group(0)
            self.assertIn("config.read_user_config_raw", real_host_text)
            self.assertRegex(
                real_host_text,
                r"(?i)re-?created\s+boards?[^.;\n]*\binherit(?:ing|s)?\b[^.;\n]*tombstone",
                "Verification Boundaries must state recreated boards inherit the archive tombstone timestamp",
            )
            self.assertNotRegex(
                real_host_text,
                r"(?i)tombstone[^.;\n]*\binherits?\b",
                "Verification Boundaries must not invert archive tombstone timestamp inheritance",
            )
            self.assertNotRegex(
                real_host_text,
                r"(?i)\binherited\s+by\b[^.;\n]*tombstone",
                "Verification Boundaries must not invert archive tombstone timestamp inheritance",
            )
            self.assertRegex(
                real_host_text,
                r"(?i)without manual settlement",
                "Verification Boundaries must note registered handoff flow runs without manual settlement",
            )
            self.assertRegex(
                real_host_text,
                r"(?i)seeded[^.;\n]*exact-frame",
                "Verification Boundaries must separate seeded manual-settlement exact-frame tests",
            )
            self.assertRegex(
                real_host_text,
                r"(?i)held-only\s+`?scan-status\.json`?",
                "Verification Boundaries must note held-only scan-status.json disk writes",
            )
            self.assertRegex(
                real_host_text,
                r"(?i)H1[^.;\n]*omit(?:ting|s)?\s+`?source`?",
                "Verification Boundaries must note H1 delivery records omitting source",
            )
