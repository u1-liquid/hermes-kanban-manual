"""Host-adapter tests for host_board.py.

Covers:
- Read-only board snapshot & revalidator (read_only_db_uri, PRAGMA query_only=1, Row,
  lossy text_factory, single BEGIN DEFERRED...ROLLBACK with before/after inode check -> board_replaced)
- Read-only proof: refused write on snapshot connection and unchanged
  kanban.db / kanban.db-wal / board.json SHA-256 digests
- Same-code revalidator for one (board, tenant, task) and worker_pid/claim backstop
  at revalidation
- Two-part dispatcher guard ((a) env pins, (b) load_config_readonly()["kanban"]
  dispatch_in_gateway is False and reconcile_orphans is False), each part falsified,
  plus merged-config truthiness and ignored env override
- Static + executed proof host modules never open, create, lock or probe
  kanban_home()/kanban/.dispatcher.lock or any <kanban.db>.dispatch.lock
- list_boards(include_archived=False) ∩ policy-approved boards with 'default' excluded
- Per-board runner.lock (fcntl.flock LOCK_EX|LOCK_NB, 0600 O_EXCL, contended -> runner_contended)
  and atomic runner.json {"v":1,"profile","instance","since"} 0600 inside leaf,
  compatible with concurrent host_store leaf validation
- Assignee gate reusing hermes_cli.kanban_db_dispatch._profile_exists_fn() with
  every listed case, fail-closed None/exception -> assignee_gate_unavailable,
  compat detector -> assignee_gate_incompatible
"""

from __future__ import annotations

import ast
import builtins
from contextlib import contextmanager
import fcntl
import hashlib
import importlib
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import stat
import sys
import tempfile
import types
import unittest
from unittest.mock import patch


REPO_ROOT = Path(__file__).resolve().parents[2]
PKG_NAME = "hermes_kanban_manual_host_board"

FORBIDDEN_NATIVE_LOCK_SYMBOLS = (
    ".dispatcher.lock",
    ".dispatch.lock",
    "_dispatch_tick_lock",
    "_acquire_singleton_lock",
    "kanban_db_connect",
    "kanban_watchers_common",
)
FORBIDDEN_HOST_BOARD_SYMBOLS = (
    *FORBIDDEN_NATIVE_LOCK_SYMBOLS,
    "open_db",
    "apply_wal_with_fallback",
    "plugin_data_dir",
    "plugin_db",
    "mkdir_under_hermes_home",
    "make_user_dir",
    "plugin_storage",
    "sqlite_util",
    "hermes_dir_acl",
    "read_board_metadata",
    "read_raw_config",
    "read_user_config_raw",
)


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


def _import_host_board():
    _load_package()
    return importlib.import_module(f"{PKG_NAME}.host_board")


def _import_host_store():
    _load_package()
    return importlib.import_module(f"{PKG_NAME}.host_store")


def _import_card_predicate():
    _load_package()
    return importlib.import_module(f"{PKG_NAME}.card_predicate")


def _import_episode_ledger():
    _load_package()
    return importlib.import_module(f"{PKG_NAME}.episode_ledger")


def _import_watchdog():
    _load_package()
    return importlib.import_module(f"{PKG_NAME}.watchdog")


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _clear_host_config_caches() -> None:
    from hermes_cli import config as hconfig
    from hermes_cli import config_effective
    from hermes_cli import profiles_run_elsewhere

    hconfig._LOAD_CONFIG_CACHE.clear()
    hconfig._RAW_CONFIG_CACHE.clear()
    hconfig._LAST_EXPANDED_CONFIG_BY_PATH.clear()
    config_effective._EFFECTIVE_CACHE.clear()
    config_effective._LAST_GOOD_USER_RAW.clear()
    config_effective._RAW_RECOVERED.clear()
    profiles_run_elsewhere._HOME_ANSWERS.clear()


@contextmanager
def _temporary_umask(mask: int):
    old = os.umask(mask)
    try:
        yield old
    finally:
        os.umask(old)


class HostBoardTests(unittest.TestCase):
    """host_board.py unit & isolated-host integration tests."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(dir=_temp_base_dir(), prefix="hostboard_")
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
            "HERMES_KANBAN_DISPATCH_IN_GATEWAY",
            "HERMES_PROFILE",
            "HERMES_PROFILE_NAME",
        ):
            os.environ.pop(key, None)

        from hermes_constants import reset_hermes_home_key_cache

        reset_hermes_home_key_cache()
        _clear_host_config_caches()
        self.addCleanup(_clear_host_config_caches)
        self.addCleanup(reset_hermes_home_key_cache)

    def _write_config_yaml(self, text: str) -> Path:
        cfg_path = self._hermes_home / "config.yaml"
        cfg_path.write_text(text, encoding="utf-8")
        _clear_host_config_caches()
        return cfg_path

    def _write_safe_dispatcher_config(self) -> Path:
        return self._write_config_yaml(
            "kanban:\n"
            "  dispatch_in_gateway: false\n"
            "  reconcile_orphans: false\n"
        )

    def _create_board(self, slug: str = "personal", *, umask_val: int | None = None) -> Path:
        from hermes_cli import kanban_db
        from hermes_cli import kanban_db_boards

        if umask_val is not None:
            with _temporary_umask(umask_val):
                kanban_db_boards.create_board(slug)
        else:
            kanban_db_boards.create_board(slug)
        bdir = kanban_db.board_dir(slug)
        self.assertTrue(bdir.is_relative_to(self._hermes_home))
        return bdir

    def _seed_manual_running_card(
        self,
        slug: str,
        *,
        assignee: str = "rory",
        tenant: str | None = "personal",
        started_at: int = 1_700_000_000,
        title: str = "Manual task",
        comments: tuple[tuple[str, str, int], ...] = (),
        parent_status: str | None = None,
    ) -> tuple[str, int]:
        from hermes_cli import kanban_db
        from hermes_cli.kanban_db_connect import connect_closing

        with connect_closing(board=slug) as conn:
            parent_ids: tuple[str, ...] = ()
            if parent_status is not None:
                pid = kanban_db.create_task(
                    conn,
                    title="Parent task",
                    assignee=assignee,
                    tenant=tenant,
                    board=slug,
                )
                if parent_status != "ready":
                    conn.execute("UPDATE tasks SET status = ? WHERE id = ?", (parent_status, pid))
                    conn.commit()
                parent_ids = (pid,)

            task_id = kanban_db.create_task(
                conn,
                title=title,
                assignee=assignee,
                tenant=tenant,
                board=slug,
            )
            claimed = kanban_db.claim_task(
                conn,
                task_id,
                claimer=f"manual:{assignee}",
                expect_assignee=assignee,
            )
            assert claimed is not None and claimed.current_run_id is not None
            run_id = int(claimed.current_run_id)
            conn.execute(
                "UPDATE tasks SET started_at = ? WHERE id = ?",
                (started_at, task_id),
            )
            conn.execute(
                "UPDATE task_runs SET started_at = ? WHERE id = ?",
                (started_at, run_id),
            )
            for pid in parent_ids:
                conn.execute(
                    "INSERT INTO task_links (parent_id, child_id) VALUES (?, ?)",
                    (pid, task_id),
                )
            for author, body, created_at in comments:
                conn.execute(
                    "INSERT INTO task_comments (task_id, author, body, created_at) "
                    "VALUES (?, ?, ?, ?)",
                    (task_id, author, body.replace("{run_id}", str(run_id)), created_at),
                )
            conn.commit()
        return task_id, run_id

    def _create_named_profile(self, name: str) -> Path:
        pdir = self._hermes_home / "profiles" / name
        pdir.mkdir(parents=True, exist_ok=True, mode=0o700)
        (pdir / "config.yaml").write_text("model: {}\n", encoding="utf-8")
        return pdir

    def _mark_profile_run_elsewhere(self, name: str, plugin: str = "remote-sandbox") -> Path:
        from hermes_cli import profiles_run_elsewhere

        marker_dir = self._hermes_home / "profiles_run_elsewhere"
        marker_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        marker = marker_dir / f"{name}.json"
        marker.write_text(
            json.dumps({"plugin": plugin, "since": "2026-01-01T00:00:00Z"}),
            encoding="utf-8",
        )
        profiles_run_elsewhere._HOME_ANSWERS.clear()
        return marker

    def test_snapshot_is_read_only_and_byte_stable(self) -> None:
        """Read-only detector: ro + query_only refuses writes and keeps kanban.db / -wal / board.json byte-identical."""
        host_board = _import_host_board()
        cp = _import_card_predicate()

        board_dir = self._create_board("personal")
        started_at = 1_700_000_000
        task_id, run_id = self._seed_manual_running_card(
            "personal",
            assignee="rory",
            tenant="personal",
            started_at=started_at,
            comments=(("rory", "[manual-progress run={run_id}] fixed parser.py", started_at + 100),),
        )

        kanban_db_file = board_dir / "kanban.db"
        wal_file = board_dir / "kanban.db-wal"
        board_json_file = board_dir / "board.json"

        # 1. Verify write refusal on the snapshot connection itself and byte stability when cleanly closed.
        db_digest_before = _sha256_file(kanban_db_file)
        board_json_digest_before = _sha256_file(board_json_file)
        wal_existed_before = wal_file.exists()
        wal_digest_before = _sha256_file(wal_file) if wal_existed_before else None

        with host_board.open_readonly_board_connection("personal") as ro_conn:
            qonly = ro_conn.execute("PRAGMA query_only").fetchone()
            self.assertIsNotNone(qonly)
            self.assertEqual(int(qonly[0]), 1)
            self.assertIs(ro_conn.row_factory, sqlite3.Row)

            for sql in (
                "INSERT INTO task_comments (task_id, author, body, created_at) "
                f"VALUES ('{task_id}', 'rory', 'illegal write', 1700000200)",
                f"UPDATE tasks SET title = 'mutated' WHERE id = '{task_id}'",
                "CREATE TABLE illegal_table (x INTEGER)",
            ):
                with self.assertRaises(sqlite3.OperationalError):
                    ro_conn.execute(sql)

        snapshots = host_board.read_board_snapshots("personal")
        self.assertEqual(len(snapshots), 1)
        snap = snapshots[0]
        self.assertEqual(snap.board_identity, "personal")
        self.assertEqual(snap.tenant, "personal")
        self.assertFalse(snap.board_archived)
        self.assertEqual(snap.task.id, task_id)
        self.assertEqual(snap.task.current_run_id, run_id)
        self.assertEqual(snap.task.assignee, "rory")
        self.assertEqual(snap.task.claim_lock, "manual:rory")
        self.assertEqual(len(snap.runs), 1)
        self.assertEqual(snap.runs[0].id, run_id)
        self.assertEqual(len(snap.comments), 1)

        reval = host_board.revalidate_card_snapshot("personal", "personal", task_id)
        self.assertEqual(reval, snap)

        decision = cp.evaluate_card_predicate(
            snap,
            now_ts=started_at + 100 + 950,
            approved_scopes=(cp.ApprovedBoardScope("personal", "personal"),),
        )
        self.assertTrue(decision.eligible, decision)
        self.assertEqual(decision.reason, "eligible_stale")

        self.assertEqual(_sha256_file(kanban_db_file), db_digest_before)
        self.assertEqual(_sha256_file(board_json_file), board_json_digest_before)
        if wal_existed_before:
            self.assertTrue(wal_file.exists())
            self.assertEqual(_sha256_file(wal_file), wal_digest_before)
        elif wal_file.exists():
            # SQLite's mode=ro WAL reader protocol may materialize an empty 0-byte -wal
            # on a cleanly-closed WAL DB; zero frames may ever be written, and a follow-up
            # read must keep kanban.db, -wal, and board.json digests byte-identical.
            self.assertEqual(wal_file.stat().st_size, 0)
            empty_wal_digest = _sha256_file(wal_file)
            self.assertEqual(host_board.read_board_snapshots("personal"), snapshots)
            self.assertEqual(_sha256_file(kanban_db_file), db_digest_before)
            self.assertEqual(_sha256_file(wal_file), empty_wal_digest)
            self.assertEqual(_sha256_file(board_json_file), board_json_digest_before)

        # 2. Prove byte stability while a live -wal file is present with uncheckpointed frames.
        writer = sqlite3.connect(str(kanban_db_file), timeout=5.0)
        self.addCleanup(writer.close)
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute(
            "INSERT INTO task_comments (task_id, author, body, created_at) "
            "VALUES (?, 'rory', 'wal-frame-comment', ?)",
            (task_id, started_at + 200),
        )
        writer.commit()
        self.assertTrue(wal_file.is_file(), "Expected live kanban.db-wal file")
        self.assertGreater(wal_file.stat().st_size, 0)

        db_digest_wal = _sha256_file(kanban_db_file)
        wal_digest_wal = _sha256_file(wal_file)
        board_json_digest_wal = _sha256_file(board_json_file)

        snapshots_wal = host_board.read_board_snapshots("personal")
        self.assertEqual(len(snapshots_wal), 1)
        self.assertEqual(len(snapshots_wal[0].comments), 2)
        self.assertEqual(snapshots_wal[0].comments[1].body, "wal-frame-comment")

        reval_wal = host_board.revalidate_card_snapshot("personal", "personal", task_id)
        self.assertEqual(reval_wal, snapshots_wal[0])

        with host_board.open_readonly_board_connection("personal") as ro_wal_conn:
            with self.assertRaises(sqlite3.OperationalError):
                ro_wal_conn.execute(
                    "UPDATE tasks SET status = 'done' WHERE id = ?", (task_id,)
                )

        self.assertEqual(_sha256_file(kanban_db_file), db_digest_wal)
        self.assertEqual(_sha256_file(wal_file), wal_digest_wal)
        self.assertEqual(_sha256_file(board_json_file), board_json_digest_wal)
        writer.close()

    def test_snapshot_lossy_text_factory_and_board_replaced_inode_check(self) -> None:
        """Lossy UTF-8 decoding, single BEGIN DEFERRED...ROLLBACK, inode check -> board_replaced, and board refusals."""
        host_board = _import_host_board()
        from hermes_cli import kanban_db_boards

        board_dir = self._create_board("lossy")
        started_at = 1_700_000_000
        task_id, _run_id = self._seed_manual_running_card(
            "lossy",
            assignee="rory",
            tenant="personal",
            started_at=started_at,
        )

        # Inject raw invalid UTF-8 bytes as TEXT into task_comments.body and tasks.title.
        kanban_db_file = board_dir / "kanban.db"
        wconn = sqlite3.connect(str(kanban_db_file))
        try:
            wconn.execute(
                "INSERT INTO task_comments (task_id, author, body, created_at) "
                "VALUES (?, 'rory', CAST(X'6180ff62' AS TEXT), ?)",
                (task_id, started_at + 50),
            )
            wconn.execute(
                "UPDATE tasks SET title = CAST(X'74ff78' AS TEXT) WHERE id = ?",
                (task_id,),
            )
            wconn.commit()
        finally:
            wconn.close()

        # Default strict sqlite3 text_factory would fail on this row; host_board must decode lossily.
        strict_conn = sqlite3.connect(str(kanban_db_file))
        try:
            with self.assertRaises(sqlite3.OperationalError):
                strict_conn.execute("SELECT body FROM task_comments WHERE task_id = ?", (task_id,)).fetchall()
        finally:
            strict_conn.close()

        snaps = host_board.read_board_snapshots("lossy")
        self.assertEqual(len(snaps), 1)
        self.assertEqual(snaps[0].comments[0].body, "a\ufffd\ufffdb")
        reval = host_board.revalidate_card_snapshot("lossy", "personal", task_id)
        self.assertIsNotNone(reval)
        assert reval is not None
        self.assertEqual(reval.comments[0].body, "a\ufffd\ufffdb")

        # Verify single BEGIN DEFERRED ... ROLLBACK transaction wraps all SELECTs.
        executed_sql: list[str] = []
        real_connect = sqlite3.connect

        class _TracingConn:
            def __init__(self, inner: sqlite3.Connection) -> None:
                self._inner = inner

            def execute(self, sql: str, *args, **kwargs):
                executed_sql.append(sql.strip().upper())
                return self._inner.execute(sql, *args, **kwargs)

            def close(self) -> None:
                self._inner.close()

            def __getattr__(self, name: str):
                return getattr(self._inner, name)

            def __setattr__(self, name: str, value):
                if name == "_inner":
                    object.__setattr__(self, name, value)
                else:
                    setattr(self._inner, name, value)

        with patch("sqlite3.connect", side_effect=lambda *a, **kw: _TracingConn(real_connect(*a, **kw))):
            host_board.read_board_snapshots("lossy")

        self.assertEqual(executed_sql.count("BEGIN DEFERRED"), 1)
        self.assertEqual(executed_sql.count("ROLLBACK"), 1)
        begin_idx = executed_sql.index("BEGIN DEFERRED")
        rollback_idx = executed_sql.index("ROLLBACK")
        self.assertLess(begin_idx, rollback_idx)
        select_indices = [i for i, s in enumerate(executed_sql) if s.startswith("SELECT ")]
        self.assertTrue(select_indices)
        self.assertTrue(all(begin_idx < idx < rollback_idx for idx in select_indices))

        # Replacing kanban.db inode mid-snapshot must raise board_replaced and close connection.
        swapped = [False]
        opened: list[sqlite3.Connection] = []

        def _swap_db_on_connect(database, *args, **kwargs):
            conn = real_connect(database, *args, **kwargs)
            opened.append(conn)
            if not swapped[0]:
                swapped[0] = True
                tmp_copy = board_dir / "kanban.db.replacement"
                tmp_copy.write_bytes(kanban_db_file.read_bytes())
                os.replace(tmp_copy, kanban_db_file)
            return conn

        with patch("sqlite3.connect", side_effect=_swap_db_on_connect):
            with self.assertRaises(host_board.HostBoardError) as ctx:
                host_board.read_board_snapshots("lossy")
        self.assertEqual(ctx.exception.code, "board_replaced")
        self.assertTrue(swapped[0])
        for c in opened:
            with self.assertRaises(sqlite3.ProgrammingError):
                c.execute("SELECT 1")

        # Replacing board_dir inode mid-snapshot (archive+recreate) must also raise board_replaced.
        swapped_dir = [False]
        opened_dir: list[sqlite3.Connection] = []

        def _swap_dir_on_connect(database, *args, **kwargs):
            conn = real_connect(database, *args, **kwargs)
            opened_dir.append(conn)
            if not swapped_dir[0]:
                swapped_dir[0] = True
                kanban_db_boards.remove_board("lossy", archive=True)
                kanban_db_boards.create_board("lossy")
            return conn

        with patch("sqlite3.connect", side_effect=_swap_dir_on_connect):
            with self.assertRaises(host_board.HostBoardError) as ctx:
                host_board.revalidate_card_snapshot("lossy", "personal", task_id)
        self.assertEqual(ctx.exception.code, "board_replaced")
        for c in opened_dir:
            with self.assertRaises(sqlite3.ProgrammingError):
                c.execute("SELECT 1")

        # Refusals: default slug, invalid slug, archived board, corrupt board.json, missing kanban.db.
        for bad_slug in ("default", "", "../escape", "BadCaps"):
            with self.assertRaises(host_board.HostBoardError) as ctx:
                host_board.read_board_snapshots(bad_slug)
            self.assertEqual(ctx.exception.code, "board_unavailable", bad_slug)

        kanban_db_boards.remove_board("lossy", archive=True)
        with self.assertRaises(host_board.HostBoardError) as ctx:
            host_board.read_board_snapshots("lossy")
        self.assertEqual(ctx.exception.code, "board_archived")

        b_corrupt = self._create_board("corruptmeta")
        (b_corrupt / "board.json").write_text("{not valid json", encoding="utf-8")
        with self.assertRaises(host_board.HostBoardError) as ctx:
            host_board.read_board_snapshots("corruptmeta")
        self.assertEqual(ctx.exception.code, "board_unavailable")

        b_nodb = self._create_board("missingdb")
        (b_nodb / "kanban.db").unlink()
        with self.assertRaises(host_board.HostBoardError) as ctx:
            host_board.read_board_snapshots("missingdb")
        self.assertEqual(ctx.exception.code, "board_unavailable")

    def test_revalidator_same_code_and_worker_pid_claim_backstop(self) -> None:
        """Revalidator catches worker_pid and native claim_lock changes before send."""
        host_board = _import_host_board()
        host_store = _import_host_store()
        cp = _import_card_predicate()
        wd = _import_watchdog()

        self._write_safe_dispatcher_config()
        board_dir = self._create_board("backstop")
        started_at = 1_700_000_000
        now_ts = started_at + 1200

        # Case 1: Native worker claims card (claim_lock changed + worker_pid set) between snapshot and revalidation.
        task_claim, _run_claim = self._seed_manual_running_card(
            "backstop",
            assignee="rory",
            tenant="personal",
            started_at=started_at,
            title="Native claim race",
        )
        # Case 2: worker_pid set directly even when claim_lock stays manual:rory.
        task_pid, _run_pid = self._seed_manual_running_card(
            "backstop",
            assignee="rory",
            tenant="personal",
            started_at=started_at,
            title="Worker pid backstop",
        )

        deliveries: list[object] = []
        mutated_for_reval: set[str] = set()
        kanban_db_file = board_dir / "kanban.db"

        real_revalidator = host_board.make_snapshot_revalidator(expected_slug="backstop")

        def _mutating_revalidator(board_identity: str, tenant: str | None, task_id: str):
            if task_id not in mutated_for_reval:
                mutated_for_reval.add(task_id)
                wconn = sqlite3.connect(str(kanban_db_file))
                try:
                    if task_id == task_claim:
                        wconn.execute(
                            "UPDATE tasks SET claim_lock = 'worker-host:4242', worker_pid = 4242 WHERE id = ?",
                            (task_id,),
                        )
                        wconn.execute(
                            "UPDATE task_runs SET claim_lock = 'worker-host:4242', worker_pid = 4242 WHERE task_id = ?",
                            (task_id,),
                        )
                    elif task_id == task_pid:
                        wconn.execute(
                            "UPDATE tasks SET worker_pid = 5151 WHERE id = ?",
                            (task_id,),
                        )
                        wconn.execute(
                            "UPDATE task_runs SET worker_pid = 5151 WHERE task_id = ?",
                            (task_id,),
                        )
                    wconn.commit()
                finally:
                    wconn.close()
            return real_revalidator(board_identity, tenant, task_id)

        with host_store.open_board_store("backstop") as bstore:
            assert bstore.ledger is not None
            scan_rt = wd.OfflineScanRuntime(
                ledger=bstore.ledger,
                shard_id="kmw:backstop",
                scanner_id="runner:inst1",
                approved_scopes=(cp.ApprovedBoardScope("backstop", "personal"),),
                clock=lambda: now_ts,
                snapshot_provider=host_board.make_snapshot_provider("backstop"),
                snapshot_revalidator=_mutating_revalidator,
                route_resolver=lambda assignee, b, t, tid, rid: wd.VerifiedAssigneeRoute(
                    assignee_id=assignee,
                    route_id="route-1",
                    channel="local",
                    authority_verified=True,
                ),
                delivery_sink=lambda req: (
                    deliveries.append(req),
                    wd.DeliveryOutcome(status="accepted", receipt_id="r1", send_nonce=req.send_nonce),
                )[1],
                dispatcher_guard=host_board.check_dispatcher_guard,
            )
            coord = wd.H1Coordinator(scan_runtime=scan_rt)
            res = coord.scan_once(respect_cadence=False)

        self.assertTrue(res["ok"], res)
        self.assertEqual(deliveries, [], "Native worker_pid / claim_lock backstop must suppress all sends")
        cards_by_id = {c["task_id"]: c for c in res["cards"]}
        self.assertEqual(cards_by_id[task_claim]["revalidation_status"], "discarded_stale_decision")
        self.assertEqual(cards_by_id[task_pid]["revalidation_status"], "discarded_stale_decision")

        # Direct predicate verification on fresh revalidated snapshots confirms exact reasons.
        snap_claim = host_board.revalidate_card_snapshot("backstop", "personal", task_claim)
        snap_pid = host_board.revalidate_card_snapshot("backstop", "personal", task_pid)
        assert snap_claim is not None and snap_pid is not None
        dec_claim = cp.evaluate_card_predicate(
            snap_claim,
            now_ts=now_ts,
            approved_scopes=(cp.ApprovedBoardScope("backstop", "personal"),),
        )
        dec_pid = cp.evaluate_card_predicate(
            snap_pid,
            now_ts=now_ts,
            approved_scopes=(cp.ApprovedBoardScope("backstop", "personal"),),
        )
        self.assertFalse(dec_claim.eligible)
        self.assertEqual(dec_claim.reason, "claim_lock_mismatch")
        self.assertFalse(dec_pid.eligible)
        self.assertEqual(dec_pid.reason, "worker_pid_present")

        # Missing card returns None; tenant mismatch fails closed via predicate.
        self.assertIsNone(host_board.revalidate_card_snapshot("backstop", "personal", "t_deadbeef"))
        snap_wrong_tenant = host_board.revalidate_card_snapshot("backstop", "other-tenant", task_pid)
        assert snap_wrong_tenant is not None
        dec_tenant = cp.evaluate_card_predicate(
            snap_wrong_tenant,
            now_ts=now_ts,
            approved_scopes=(cp.ApprovedBoardScope("backstop", "other-tenant"),),
        )
        self.assertFalse(dec_tenant.eligible)
        self.assertEqual(dec_tenant.reason, "tenant_mismatch")

    def test_dispatcher_guard_two_parts_and_f1_truthiness(self) -> None:
        """Falsify each dispatcher guard part ((a) env pins and (b) merged config), plus merged-config truthiness and ignored env override."""
        host_board = _import_host_board()

        # Absent config.yaml -> DEFAULT_CONFIG has dispatch_in_gateway=True, reconcile_orphans=True -> fails closed.
        ok, reason = host_board.check_dispatcher_guard()
        self.assertFalse(ok)
        self.assertEqual(reason, "dispatch_in_gateway_enabled")
        self.assertTrue(host_board.dispatch_in_gateway_enabled())

        # Both explicitly false -> guard passes.
        self._write_safe_dispatcher_config()
        self.assertEqual(host_board.check_dispatcher_guard(), (True, "ok"))
        self.assertFalse(host_board.dispatch_in_gateway_enabled())

        # Part (a): each env pin individually falsifies the guard.
        for env_var, val in (
            ("HERMES_KANBAN_TASK", "t_4a1b2c01"),
            ("HERMES_KANBAN_DB", str(self._root / "other.db")),
            ("HERMES_KANBAN_HOME", str(self._root / "other_home")),
            ("HERMES_KANBAN_BOARD", "personal"),
        ):
            with patch.dict(os.environ, {env_var: val}, clear=False):
                ok, reason = host_board.check_dispatcher_guard()
                self.assertFalse(ok, f"{env_var} should fail guard (a)")
                self.assertIn(env_var, reason)

        # Part (b): falsify dispatch_in_gateway and reconcile_orphans individually and with non-bools.
        cases = (
            ("kanban:\n  dispatch_in_gateway: true\n  reconcile_orphans: false\n", True),
            ("kanban:\n  dispatch_in_gateway: false\n  reconcile_orphans: true\n", False),
            ("kanban:\n  dispatch_in_gateway: false\n", False),  # reconcile_orphans defaults True
            ("kanban:\n  reconcile_orphans: false\n", True),  # dispatch_in_gateway defaults True
            ('kanban:\n  dispatch_in_gateway: "false"\n  reconcile_orphans: false\n', True),  # truthy non-bool
            ("kanban:\n  dispatch_in_gateway: 1\n  reconcile_orphans: false\n", True),  # truthy non-bool
            ('kanban:\n  dispatch_in_gateway: "yes"\n  reconcile_orphans: false\n', True),  # truthy non-bool
            ("kanban:\n  dispatch_in_gateway: 0\n  reconcile_orphans: false\n", False),  # non-bool fails `is False`
            ('kanban:\n  dispatch_in_gateway: ""\n  reconcile_orphans: false\n', False),  # non-bool fails `is False`
            ("kanban:\n  dispatch_in_gateway: null\n  reconcile_orphans: false\n", False),  # non-bool fails `is False`
            ("kanban:\n  dispatch_in_gateway: false\n  reconcile_orphans: 0\n", False),
            ("kanban:\n  dispatch_in_gateway: false\n  reconcile_orphans: null\n", False),
            ("kanban: not-a-mapping\n", True),
        )
        for yaml_text, expected_enabled in cases:
            self._write_config_yaml(yaml_text)
            ok, reason = host_board.check_dispatcher_guard()
            self.assertFalse(ok, f"Expected guard failure for:\n{yaml_text}")
            self.assertTrue(reason and reason != "ok")
            self.assertEqual(
                host_board.dispatch_in_gateway_enabled(),
                expected_enabled,
                f"Truthiness mismatch for:\n{yaml_text}",
            )

        # Conservative rule: HERMES_KANBAN_DISPATCH_IN_GATEWAY=0 / false env override is IGNORED.
        self._write_config_yaml(
            "kanban:\n"
            "  dispatch_in_gateway: true\n"
            "  reconcile_orphans: false\n"
        )
        for env_val in ("0", "false", "False", "no", "off"):
            with patch.dict(os.environ, {"HERMES_KANBAN_DISPATCH_IN_GATEWAY": env_val}, clear=False):
                self.assertTrue(
                    host_board.dispatch_in_gateway_enabled(),
                    f"Env override {env_val!r} must be ignored conservatively",
                )
                ok, reason = host_board.check_dispatcher_guard()
                self.assertFalse(ok)
                self.assertEqual(reason, "dispatch_in_gateway_enabled")

        # load_config_readonly exception -> fails closed.
        with patch.object(host_board, "load_config_readonly", side_effect=RuntimeError("boom")):
            ok, reason = host_board.check_dispatcher_guard()
            self.assertFalse(ok)
            self.assertEqual(reason, "dispatcher_config_unavailable")

    def test_guard_never_touches_native_dispatch_locks(self) -> None:
        """Static and executed proof: host modules never open, create, lock or probe .dispatcher.lock or <kanban.db>.dispatch.lock."""
        host_board = _import_host_board()
        host_store = _import_host_store()
        from hermes_cli import kanban_db, kanban_db_connect
        from gateway import kanban_watchers_common

        # 1. Static check across host_board.py and host_store.py.
        board_src_path = Path(host_board.__file__).resolve()
        store_src_path = Path(host_store.__file__).resolve()
        self.assertEqual(board_src_path, REPO_ROOT / "host_board.py")
        self.assertEqual(store_src_path, REPO_ROOT / "host_store.py")

        board_src = board_src_path.read_text(encoding="utf-8")
        store_src = store_src_path.read_text(encoding="utf-8")

        for sym in FORBIDDEN_HOST_BOARD_SYMBOLS:
            self.assertNotIn(sym, board_src, f"Forbidden symbol {sym!r} in host_board.py")
        self.assertNotIn("if __package__", board_src, "New module must use package-relative imports only")

        for sym in FORBIDDEN_NATIVE_LOCK_SYMBOLS:
            self.assertNotIn(sym, store_src, f"Forbidden native lock symbol {sym!r} in host_store.py")

        for path, src in ((board_src_path, board_src), (store_src_path, store_src)):
            tree = ast.parse(src, filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        for sym in FORBIDDEN_NATIVE_LOCK_SYMBOLS:
                            self.assertNotIn(sym, alias.name)
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    for sym in FORBIDDEN_NATIVE_LOCK_SYMBOLS:
                        self.assertNotIn(sym, mod)
                    for alias in node.names:
                        self.assertNotIn(alias.name, FORBIDDEN_NATIVE_LOCK_SYMBOLS)
                elif isinstance(node, ast.Attribute):
                    self.assertNotIn(node.attr, FORBIDDEN_NATIVE_LOCK_SYMBOLS)
                elif isinstance(node, ast.Name):
                    self.assertNotIn(node.id, FORBIDDEN_NATIVE_LOCK_SYMBOLS)

        # 2. Executed check — absent native lock files stay absent.
        self._write_safe_dispatcher_config()
        board_dir = self._create_board("nolock")
        task_id, _ = self._seed_manual_running_card("nolock", assignee="rory", tenant="personal")

        global_lock = kanban_db.kanban_home() / "kanban" / ".dispatcher.lock"
        board_lock = board_dir / "kanban.db.dispatch.lock"
        self.assertFalse(global_lock.exists())
        self.assertFalse(board_lock.exists())

        self.assertEqual(host_board.check_dispatcher_guard(), (True, "ok"))
        self.assertEqual(host_board.list_approved_boards(["nolock"]), ("nolock",))
        self.assertEqual(len(host_board.read_board_snapshots("nolock")), 1)
        self.assertIsNotNone(host_board.revalidate_card_snapshot("nolock", "personal", task_id))
        res = host_board.acquire_board_runner_lock("nolock", profile="rory")
        self.assertTrue(res.acquired)
        assert res.lease is not None
        res.lease.release()
        _ = host_board.build_assignee_gate().check("rory")

        self.assertFalse(global_lock.exists(), ".dispatcher.lock must remain absent")
        self.assertFalse(board_lock.exists(), "<kanban.db>.dispatch.lock must remain absent")

        # 3. Executed check — present & externally flocked lock files keep identical inode/mtime and are never opened.
        global_lock.parent.mkdir(parents=True, exist_ok=True)
        global_lock.write_text("native-global-lock", encoding="utf-8")
        board_lock.write_text("native-board-lock", encoding="utf-8")

        g_handle = global_lock.open("r+b")
        self.addCleanup(g_handle.close)
        b_handle = board_lock.open("r+b")
        self.addCleanup(b_handle.close)
        fcntl.flock(g_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        self.addCleanup(lambda: fcntl.flock(g_handle.fileno(), fcntl.LOCK_UN))
        fcntl.flock(b_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        self.addCleanup(lambda: fcntl.flock(b_handle.fileno(), fcntl.LOCK_UN))

        def _sig(p: Path) -> tuple[int, int, int, int]:
            st = os.lstat(p)
            return (st.st_dev, st.st_ino, st.st_mtime_ns, st.st_size)

        g_before = _sig(global_lock)
        b_before = _sig(board_lock)
        forbidden_names = (".dispatcher.lock", ".dispatch.lock")

        real_builtin_open = builtins.open
        real_os_open = os.open
        real_path_open = Path.open

        def _guarded_builtin_open(file, *args, **kwargs):
            if not isinstance(file, int):
                s = os.fspath(file)
                if any(tok in s for tok in forbidden_names):
                    raise AssertionError(f"Forbidden open() on native dispatch lock: {s!r}")
            return real_builtin_open(file, *args, **kwargs)

        def _guarded_os_open(path, *args, **kwargs):
            s = os.fspath(path)
            if any(tok in s for tok in forbidden_names):
                raise AssertionError(f"Forbidden os.open() on native dispatch lock: {s!r}")
            return real_os_open(path, *args, **kwargs)

        def _guarded_path_open(self_path, *args, **kwargs):
            s = os.fspath(self_path)
            if any(tok in s for tok in forbidden_names):
                raise AssertionError(f"Forbidden Path.open() on native dispatch lock: {s!r}")
            return real_path_open(self_path, *args, **kwargs)

        with (
            patch.object(builtins, "open", side_effect=_guarded_builtin_open),
            patch.object(os, "open", side_effect=_guarded_os_open),
            patch.object(Path, "open", autospec=True, side_effect=_guarded_path_open),
            patch.object(
                kanban_db_connect,
                "_dispatch_tick_lock",
                side_effect=AssertionError("_dispatch_tick_lock must never be called"),
            ),
            patch.object(
                kanban_watchers_common,
                "_acquire_singleton_lock",
                side_effect=AssertionError("_acquire_singleton_lock must never be called"),
            ),
        ):
            self.assertEqual(host_board.check_dispatcher_guard(), (True, "ok"))
            self.assertEqual(host_board.list_approved_boards(["nolock"]), ("nolock",))
            self.assertEqual(len(host_board.read_board_snapshots("nolock")), 1)
            self.assertIsNotNone(host_board.revalidate_card_snapshot("nolock", "personal", task_id))
            res2 = host_board.acquire_board_runner_lock("nolock", profile="rory")
            self.assertTrue(res2.acquired)
            assert res2.lease is not None
            res2.lease.release()

        self.assertEqual(_sig(global_lock), g_before, ".dispatcher.lock inode/mtime must not change")
        self.assertEqual(_sig(board_lock), b_before, "<kanban.db>.dispatch.lock inode/mtime must not change")

    def test_list_approved_boards_intersects_policy_and_excludes_default_and_archived(self) -> None:
        """list_boards(include_archived=False) ∩ policy-approved boards, 'default' and archived excluded."""
        host_board = _import_host_board()
        host_store = _import_host_store()
        from hermes_cli import kanban_db_boards

        self._create_board("alpha")
        self._create_board("beta")
        self._create_board("gamma")
        self._create_board("archived_one")
        kanban_db_boards.remove_board("archived_one", archive=True)

        approved = host_board.list_approved_boards(
            ["default", "beta", "alpha", "archived_one", "missing_board", "../escape", "BadCaps"]
        )
        self.assertEqual(approved, ("alpha", "beta"))
        self.assertNotIn("default", approved)
        self.assertNotIn("gamma", approved)
        self.assertNotIn("archived_one", approved)

        # Env override refuses fail-closed with HostBoardError (never leaks HostStorageError).
        with patch.dict(os.environ, {"HERMES_KANBAN_HOME": str(self._root / "alt")}, clear=False):
            with self.assertRaises(host_board.HostBoardError) as ctx:
                host_board.list_approved_boards(["alpha"])
            self.assertNotIsInstance(ctx.exception, host_store.HostStorageError)
            self.assertEqual(ctx.exception.code, "storage_env_override")
            self.assertIsInstance(ctx.exception.__cause__, host_store.HostStorageError)

        # Non-canonical kanban_home() refusal also surfaces HostBoardError with storage reason.
        from hermes_cli import kanban_db

        other_root = self._root / "other_root"
        other_root.mkdir(mode=0o700)
        with patch.object(kanban_db, "kanban_home", return_value=other_root):
            with self.assertRaises(host_board.HostBoardError) as ctx:
                host_board.list_approved_boards(["alpha"])
            self.assertNotIsInstance(ctx.exception, host_store.HostStorageError)
            self.assertEqual(ctx.exception.code, "storage_env_override")

        # Catch only HostStorageError from check_kanban_storage_root (unexpected errors are not swallowed).
        with patch.object(host_store, "check_kanban_storage_root", side_effect=RuntimeError("unexpected")):
            with self.assertRaises(RuntimeError):
                host_board.list_approved_boards(["alpha"])

    def test_runner_lock_contention_and_atomic_runner_json_compatible_with_host_store(self) -> None:
        """Per-board runner.lock (0600 O_EXCL, LOCK_EX|LOCK_NB, runner_contended) and atomic runner.json 0600 safe with concurrent host_store leaf validation."""
        host_board = _import_host_board()
        host_store = _import_host_store()
        from hermes_cli import kanban_db_boards

        with _temporary_umask(0o002):
            board_dir = self._create_board("runnerb")
            os.chmod(board_dir, 0o775)

            # Capture staging temp filename used during runner.json atomic write.
            observed_tmps: list[str] = []
            real_replace = os.replace

            def _spy_replace(src, dst, *args, **kwargs):
                if os.fspath(dst) == "runner.json":
                    observed_tmps.append(os.fspath(src))
                return real_replace(src, dst, *args, **kwargs)

            with patch("os.replace", side_effect=_spy_replace):
                res1 = host_board.acquire_board_runner_lock(
                    "runnerb",
                    profile="yulia",
                    clock=lambda: 1_700_123_456,
                )

            self.assertTrue(res1.acquired)
            self.assertEqual(res1.reason, "ok")
            assert res1.lease is not None
            self.addCleanup(res1.lease.release)

            leaf = board_dir / "hermes-kanban-manual"
            self.assertEqual(stat.S_IMODE(os.lstat(leaf).st_mode), 0o700)
            self.assertEqual(stat.S_IMODE(os.lstat(board_dir).st_mode), 0o775)

            lock_path = leaf / "runner.lock"
            record_path = leaf / "runner.json"
            for path in (lock_path, record_path):
                st = os.lstat(path)
                self.assertTrue(stat.S_ISREG(st.st_mode), path.name)
                self.assertEqual(stat.S_IMODE(st.st_mode), 0o600, f"{path.name} mode={oct(st.st_mode)}")
                self.assertEqual(st.st_nlink, 1, path.name)

            # Verify runner.json exact schema and values.
            parsed = json.loads(record_path.read_text(encoding="utf-8"))
            self.assertEqual(set(parsed.keys()), {"v", "profile", "instance", "since"})
            self.assertEqual(parsed["v"], 1)
            self.assertEqual(parsed["profile"], "yulia")
            self.assertEqual(parsed["since"], 1_700_123_456)
            self.assertRegex(parsed["instance"], r"\A[0-9a-f]{32}\Z")
            self.assertEqual(parsed, res1.record)
            self.assertEqual(host_board.read_runner_record("runnerb"), parsed)

            # Verify atomic temp file inside leaf uses dedicated .runner.<16hex>.tmp and is compatible with host_store.
            self.assertEqual(len(observed_tmps), 1)
            staging_tmp = observed_tmps[0]
            self.assertNotIn("/", staging_tmp)
            self.assertRegex(staging_tmp, r"\A\.runner\.[0-9a-f]{16}\.tmp\Z")

            # Concurrent host_store open/tick validation must succeed both normally AND if staging_tmp vanishes mid-listdir.
            with host_store.open_board_store("runnerb") as bstore:
                bstore.check_board_identity()

            real_listdir = os.listdir
            real_lstat = os.lstat

            def _listdir_with_vanishing_runner_tmp(path):
                entries = list(real_listdir(path))
                if "runner.lock" in entries and staging_tmp not in entries:
                    entries.append(staging_tmp)
                return entries

            def _lstat_vanishing_runner_tmp(path, *args, **kwargs):
                if os.fspath(path) == staging_tmp:
                    raise FileNotFoundError(2, "No such file or directory", staging_tmp)
                return real_lstat(path, *args, **kwargs)

            with (
                patch("os.listdir", side_effect=_listdir_with_vanishing_runner_tmp),
                patch("os.lstat", side_effect=_lstat_vanishing_runner_tmp),
            ):
                with host_store.open_board_store("runnerb") as bstore:
                    bstore.check_board_identity()

            # Contention in the same process (separate open file description) -> runner_contended, runner.json untouched.
            res_contended = host_board.acquire_board_runner_lock(
                "runnerb",
                profile="rory",
                clock=lambda: 1_700_999_999,
            )
            self.assertFalse(res_contended.acquired)
            self.assertEqual(res_contended.reason, "runner_contended")
            self.assertIsNone(res_contended.lease)
            self.assertIsNone(res_contended.record)
            self.assertEqual(json.loads(record_path.read_text(encoding="utf-8")), parsed)

            # Release -> next acquire succeeds and atomically updates runner.json.
            res1.lease.release()
            res1.lease.release()  # idempotent
            self.assertFalse(res1.lease.held)

            res2 = host_board.acquire_board_runner_lock(
                "runnerb",
                profile="rory",
                clock=lambda: 1_700_200_000,
            )
            self.assertTrue(res2.acquired)
            assert res2.lease is not None
            self.addCleanup(res2.lease.release)
            parsed2 = json.loads(record_path.read_text(encoding="utf-8"))
            self.assertEqual(parsed2["profile"], "rory")
            self.assertEqual(parsed2["since"], 1_700_200_000)
            self.assertNotEqual(parsed2["instance"], parsed["instance"])
            res2.lease.release()

        # Archived board refuses without creating leaf or runner.lock.
        b_arch = self._create_board("archrunner")
        kanban_db_boards.remove_board("archrunner", archive=True)
        with self.assertRaises(host_board.HostBoardError) as ctx:
            host_board.acquire_board_runner_lock("archrunner", profile="rory")
        self.assertEqual(ctx.exception.code, "board_archived")
        self.assertFalse((b_arch / "hermes-kanban-manual").exists())

    def test_assignee_gate_reuses_native_gate_fail_closed(self) -> None:
        """Assignee gate reuses _profile_exists_fn() across every case, agrees with native predicate & summary, fails closed on None/exception/incompat."""
        host_board = _import_host_board()
        from hermes_cli import kanban_db_dispatch, managed_scope

        self._create_named_profile("alice")
        self._create_named_profile("bob")
        self._create_named_profile("charlie")
        self._create_named_profile("remote_p")
        self._mark_profile_run_elsewhere("remote_p")

        probe_profiles = ("default", "alice", "bob", "charlie", "remote_p", "ghost")

        def _assert_matches_native(case_label: str, expected_summary_sub: str | None = None) -> None:
            native_pred = kanban_db_dispatch._profile_exists_fn()
            self.assertIsNotNone(native_pred, f"Native predicate unexpectedly None in {case_label}")
            assert native_pred is not None
            summary = kanban_db_dispatch.dispatch_profile_allowlist_summary()
            if expected_summary_sub is not None:
                self.assertIn(expected_summary_sub, summary, f"{case_label}: summary={summary!r}")

            gate = host_board.build_assignee_gate()
            self.assertTrue(gate.available, f"{case_label}: gate unavailable ({gate.detail})")
            for prof in probe_profiles:
                expected = bool(native_pred(prof))
                dec = gate.check(prof)
                self.assertEqual(
                    dec.allowed,
                    expected,
                    f"{case_label} profile={prof!r}: plugin={dec} native={expected} summary={summary!r}",
                )
                self.assertEqual(dec.reason, "ok" if expected else "assignee_not_claimable")

        # 1. Key absent -> any existing profile not run elsewhere; summary == 'any'.
        self._write_config_yaml("kanban:\n  dispatch_in_gateway: false\n")
        _assert_matches_native("key_absent", "any")
        gate = host_board.build_assignee_gate()
        self.assertTrue(gate.check("alice").allowed)
        self.assertTrue(gate.check("default").allowed)
        self.assertFalse(gate.check("remote_p").allowed)
        self.assertFalse(gate.check("ghost").allowed)

        # 2. Empty list -> none claimable.
        self._write_config_yaml("kanban:\n  dispatch_profiles: []\n")
        _assert_matches_native("empty_list", "none (fail-closed:")
        self.assertFalse(host_board.build_assignee_gate().check("alice").allowed)

        # 3a. null value -> none claimable.
        self._write_config_yaml("kanban:\n  dispatch_profiles: null\n")
        _assert_matches_native("null_value", "none (fail-closed:")
        self.assertFalse(host_board.build_assignee_gate().check("alice").allowed)

        # 3b. Bare key -> none claimable.
        self._write_config_yaml("kanban:\n  dispatch_profiles:\n")
        _assert_matches_native("bare_key", "none (fail-closed:")
        self.assertFalse(host_board.build_assignee_gate().check("alice").allowed)

        # 4. List including run-elsewhere profile & unlisted existing profile.
        self._write_config_yaml("kanban:\n  dispatch_profiles:\n    - alice\n    - remote_p\n")
        _assert_matches_native("list_with_run_elsewhere", "alice, remote_p")
        gate = host_board.build_assignee_gate()
        self.assertTrue(gate.check("alice").allowed)
        self.assertFalse(gate.check("bob").allowed)  # unlisted existing -> excluded
        self.assertFalse(gate.check("remote_p").allowed)  # listed but run-elsewhere -> excluded
        self.assertFalse(gate.check("default").allowed)  # unlisted -> excluded

        # 5. Comma string.
        self._write_config_yaml('kanban:\n  dispatch_profiles: "alice, bob"\n')
        _assert_matches_native("comma_string", "alice, bob")
        gate = host_board.build_assignee_gate()
        self.assertTrue(gate.check("alice").allowed)
        self.assertTrue(gate.check("bob").allowed)
        self.assertFalse(gate.check("charlie").allowed)

        # 6. Invalid name in list (mixed with valid, and invalid-only).
        self._write_config_yaml('kanban:\n  dispatch_profiles:\n    - ""\n    - "../bad"\n    - "alice"\n    - "bad name!"\n')
        _assert_matches_native("invalid_mixed", "alice")
        gate = host_board.build_assignee_gate()
        self.assertTrue(gate.check("alice").allowed)
        self.assertFalse(gate.check("bob").allowed)
        self.assertFalse(gate.check("../bad").allowed)
        self.assertFalse(gate.check("bad name!").allowed)

        self._write_config_yaml('kanban:\n  dispatch_profiles:\n    - ""\n    - "   "\n')
        _assert_matches_native("invalid_only", "none (fail-closed:")
        self.assertFalse(host_board.build_assignee_gate().check("alice").allowed)

        # 7. Non-mapping kanban section -> none claimable.
        self._write_config_yaml("kanban: not-a-mapping\n")
        _assert_matches_native("non_mapping_kanban", "none (fail-closed:")
        self.assertFalse(host_board.build_assignee_gate().check("alice").allowed)

        # 8. Unparseable config.yaml -> none claimable, NEVER 'any'.
        self._write_config_yaml("kanban: [unclosed\n")
        _assert_matches_native("unparseable_yaml", "none (fail-closed:")
        self.assertNotEqual(kanban_db_dispatch.dispatch_profile_allowlist_summary(), "any")
        self.assertFalse(host_board.build_assignee_gate().check("alice").allowed)

        # 9. Managed overlay supplies dispatch_profiles while user file lacks it -> overlay honoured.
        self._write_config_yaml("kanban:\n  dispatch_in_gateway: false\n")
        overlay_cfg = {"kanban": {"dispatch_profiles": ["bob"]}}

        with patch.object(managed_scope, "load_managed_config", return_value=overlay_cfg):
            _clear_host_config_caches()
            _assert_matches_native("managed_overlay", "bob")
            gate = host_board.build_assignee_gate()
            self.assertTrue(gate.check("bob").allowed)
            self.assertFalse(gate.check("alice").allowed)
        _clear_host_config_caches()

        # 10. Compat detector passes on live isolated module.
        self.assertEqual(host_board.check_assignee_gate_compat(), (True, "ok"))

        # 11. Gate symbol missing -> assignee_gate_unavailable with visible assignee_gate_incompatible.
        missing_mod = types.SimpleNamespace()
        self.assertEqual(
            host_board.check_assignee_gate_compat(missing_mod),
            (False, "assignee_gate_incompatible"),
        )
        gate_missing = host_board.build_assignee_gate(missing_mod)
        self.assertFalse(gate_missing.available)
        self.assertEqual(gate_missing.reason, "assignee_gate_unavailable")
        self.assertEqual(gate_missing.detail, "assignee_gate_incompatible")
        dec_missing = gate_missing.check("alice")
        self.assertFalse(dec_missing.allowed)
        self.assertEqual(dec_missing.reason, "assignee_gate_unavailable")
        self.assertEqual(dec_missing.detail, "assignee_gate_incompatible")

        # 12. Changed signature / non-callable symbol -> assignee_gate_incompatible.
        bad_sig_mod = types.SimpleNamespace(_profile_exists_fn=lambda required_arg: (lambda _n: True))
        self.assertEqual(
            host_board.check_assignee_gate_compat(bad_sig_mod),
            (False, "assignee_gate_incompatible"),
        )
        gate_badsig = host_board.build_assignee_gate(bad_sig_mod)
        self.assertFalse(gate_badsig.available)
        self.assertEqual(gate_badsig.detail, "assignee_gate_incompatible")

        non_callable_ret_mod = types.SimpleNamespace(_profile_exists_fn=lambda: "not-a-callable")
        gate_badret = host_board.build_assignee_gate(non_callable_ret_mod)
        self.assertFalse(gate_badret.available)
        self.assertEqual(gate_badret.reason, "assignee_gate_unavailable")
        self.assertEqual(gate_badret.detail, "assignee_gate_incompatible")

        # 13. Fail-closed None return (native would trust assignee; plugin MUST refuse).
        none_mod = types.SimpleNamespace(_profile_exists_fn=lambda: None)
        gate_none = host_board.build_assignee_gate(none_mod)
        self.assertFalse(gate_none.available)
        self.assertEqual(gate_none.reason, "assignee_gate_unavailable")
        dec_none = gate_none.check("alice")
        self.assertFalse(dec_none.allowed)
        self.assertEqual(dec_none.reason, "assignee_gate_unavailable")

        # 14. Exceptions from gate builder and from returned predicate -> assignee_gate_unavailable.
        raising_mod = types.SimpleNamespace(_profile_exists_fn=lambda: (_ for _ in ()).throw(RuntimeError("boom")))
        gate_err = host_board.build_assignee_gate(raising_mod)
        self.assertFalse(gate_err.available)
        self.assertEqual(gate_err.reason, "assignee_gate_unavailable")
        self.assertEqual(gate_err.check("alice").reason, "assignee_gate_unavailable")

        def _raising_pred(_name: str) -> bool:
            raise OSError("pred failure")

        pred_err_mod = types.SimpleNamespace(_profile_exists_fn=lambda: _raising_pred)
        gate_pred_err = host_board.build_assignee_gate(pred_err_mod)
        self.assertTrue(gate_pred_err.available)
        dec_pred_err = gate_pred_err.check("alice")
        self.assertFalse(dec_pred_err.allowed)
        self.assertEqual(dec_pred_err.reason, "assignee_gate_unavailable")

    def test_dispatcher_guard_exact_reason_labels_and_single_source(self) -> None:
        """Single-source dispatch_in_gateway_enabled and exact *_enabled / *_not_false labels."""
        host_board = _import_host_board()

        # Falsy non-bool dispatch_in_gateway -> dispatch_in_gateway_not_false (fail-closed).
        for yaml_text in (
            "kanban:\n  dispatch_in_gateway: 0\n  reconcile_orphans: false\n",
            'kanban:\n  dispatch_in_gateway: ""\n  reconcile_orphans: false\n',
            "kanban:\n  dispatch_in_gateway: null\n  reconcile_orphans: false\n",
        ):
            self._write_config_yaml(yaml_text)
            self.assertFalse(host_board.dispatch_in_gateway_enabled(), yaml_text)
            self.assertEqual(
                host_board.check_dispatcher_guard(),
                (False, "dispatch_in_gateway_not_false"),
                yaml_text,
            )

        # Truthy or absent dispatch_in_gateway -> dispatch_in_gateway_enabled.
        for yaml_text in (
            "kanban:\n  dispatch_in_gateway: true\n  reconcile_orphans: false\n",
            "kanban:\n  dispatch_in_gateway: 1\n  reconcile_orphans: false\n",
            'kanban:\n  dispatch_in_gateway: "false"\n  reconcile_orphans: false\n',
            "kanban:\n  reconcile_orphans: false\n",
        ):
            self._write_config_yaml(yaml_text)
            self.assertTrue(host_board.dispatch_in_gateway_enabled(), yaml_text)
            self.assertEqual(
                host_board.check_dispatcher_guard(),
                (False, "dispatch_in_gateway_enabled"),
                yaml_text,
            )

        # Present falsy non-bool reconcile_orphans -> reconcile_orphans_not_false (fail-closed).
        for yaml_text in (
            "kanban:\n  dispatch_in_gateway: false\n  reconcile_orphans: 0\n",
            'kanban:\n  dispatch_in_gateway: false\n  reconcile_orphans: ""\n',
            "kanban:\n  dispatch_in_gateway: false\n  reconcile_orphans: null\n",
        ):
            self._write_config_yaml(yaml_text)
            self.assertEqual(
                host_board.check_dispatcher_guard(),
                (False, "reconcile_orphans_not_false"),
                yaml_text,
            )

        # Absent or truthy reconcile_orphans -> reconcile_orphans_enabled.
        for yaml_text in (
            "kanban:\n  dispatch_in_gateway: false\n",
            "kanban:\n  dispatch_in_gateway: false\n  reconcile_orphans: true\n",
            "kanban:\n  dispatch_in_gateway: false\n  reconcile_orphans: 1\n",
            'kanban:\n  dispatch_in_gateway: false\n  reconcile_orphans: "false"\n',
        ):
            self._write_config_yaml(yaml_text)
            self.assertEqual(
                host_board.check_dispatcher_guard(),
                (False, "reconcile_orphans_enabled"),
                yaml_text,
            )

        # Absent keys in raw returned mapping (bypassing DEFAULT_CONFIG merge) also fail as *_enabled.
        with patch.object(host_board, "load_config_readonly", return_value={"kanban": {}}):
            self.assertEqual(host_board.check_dispatcher_guard(), (False, "dispatch_in_gateway_enabled"))
        with patch.object(
            host_board,
            "load_config_readonly",
            return_value={"kanban": {"dispatch_in_gateway": False}},
        ):
            self.assertEqual(host_board.check_dispatcher_guard(), (False, "reconcile_orphans_enabled"))

        # Strict bool False for both -> passes.
        self._write_safe_dispatcher_config()
        self.assertEqual(host_board.check_dispatcher_guard(), (True, "ok"))

        # Static single-source check: check_dispatcher_guard calls dispatch_in_gateway_enabled without a redundant `or`.
        board_src = (REPO_ROOT / "host_board.py").read_text(encoding="utf-8")
        tree = ast.parse(board_src, filename="host_board.py")
        guard_fn = next(
            node
            for node in tree.body
            if isinstance(node, ast.FunctionDef) and node.name == "check_dispatcher_guard"
        )
        enabled_if_nodes = [
            node
            for node in ast.walk(guard_fn)
            if isinstance(node, ast.If)
            and any(
                isinstance(sub, ast.Call)
                and isinstance(sub.func, ast.Name)
                and sub.func.id == "dispatch_in_gateway_enabled"
                for sub in ast.walk(node.test)
            )
        ]
        self.assertEqual(len(enabled_if_nodes), 1)
        self.assertIsInstance(enabled_if_nodes[0].test, ast.Call)

    def test_h3_board_leaf_validation_consolidated_in_host_store(self) -> None:
        """host_board avoids duplicated validators, uses public host_store helpers with no host_store._* access, and preserves HostBoardError behaviour."""
        host_board = _import_host_board()
        host_store = _import_host_store()

        board_path = REPO_ROOT / "host_board.py"
        tree = ast.parse(board_path.read_text(encoding="utf-8"), filename=str(board_path))

        forbidden_defs = {
            "_validate_named_slug",
            "_validate_board_slug",
            "_open_board_dir_fd",
            "_read_board_json_strict",
            "_open_or_create_leaf_fd",
            "_ensure_leaf_file_0600",
            "_o_cloexec",
            "_o_nofollow",
            "_o_directory",
            "_BOARD_SLUG_RE",
        }
        defined_names: set[str] = set()
        host_store_attrs_used: set[str] = set()

        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                defined_names.add(node.name)
            elif isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        defined_names.add(target.id)
            elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
                defined_names.add(node.target.id)
            elif isinstance(node, ast.Attribute):
                if isinstance(node.value, ast.Name) and node.value.id == "host_store":
                    self.assertFalse(
                        node.attr.startswith("_"),
                        f"host_board.py must not reference private host_store.{node.attr}",
                    )
                    host_store_attrs_used.add(node.attr)
            elif isinstance(node, ast.ImportFrom) and node.module and node.module.endswith("host_store"):
                for alias in node.names:
                    self.assertFalse(
                        alias.name.startswith("_"),
                        f"host_board.py must not import private host_store.{alias.name}",
                    )
                    host_store_attrs_used.add(alias.name)

        self.assertEqual(defined_names & forbidden_defs, set(), f"Duplicated helpers still in host_board.py: {defined_names & forbidden_defs}")

        required_public_helpers = {
            "BOARD_SLUG_RE",
            "validate_board_slug",
            "open_board_dir_fd",
            "read_board_json_strict",
            "open_or_create_leaf_fd",
            "ensure_leaf_file_0600",
            "o_cloexec",
            "o_nofollow",
        }
        for helper in required_public_helpers:
            self.assertTrue(hasattr(host_store, helper), f"host_store missing public helper {helper!r}")
            self.assertIn(helper, host_store_attrs_used, f"host_board.py does not use host_store.{helper}")
        self.assertTrue(hasattr(host_store, "o_directory"), "host_store missing public helper 'o_directory'")

        # Verify error translation preserves HostBoardError + exact reason codes (never leaking HostStorageError).
        with self.assertRaises(host_board.HostBoardError) as ctx:
            host_board.make_snapshot_provider("default")
        self.assertEqual(ctx.exception.code, "board_unavailable")

        b_sym = self._create_board("symleafb")
        decoy = self._root / "decoy_leaf_b"
        decoy.mkdir(mode=0o700)
        os.symlink(decoy, b_sym / "hermes-kanban-manual")
        with self.assertRaises(host_board.HostBoardError) as ctx:
            host_board.acquire_board_runner_lock("symleafb", profile="runner_p")
        self.assertNotIsInstance(ctx.exception, host_store.HostStorageError)
        self.assertEqual(ctx.exception.code, "storage_permissions")
        self.assertIsNone(host_board.read_runner_record("symleafb"))

    def test_h4_no_unused_only_running_false_branch(self) -> None:
        """Unused only_running=False branch without task_id and its parameter are absent."""
        host_board = _import_host_board()
        from hermes_cli import kanban_db
        from hermes_cli.kanban_db_connect import connect_closing

        board_path = REPO_ROOT / "host_board.py"
        board_src = board_path.read_text(encoding="utf-8")
        tree = ast.parse(board_src, filename=str(board_path))

        for fn_name in ("_read_snapshots_impl", "read_board_snapshots", "make_snapshot_provider"):
            fn = next(
                node
                for node in tree.body
                if isinstance(node, ast.FunctionDef) and node.name == fn_name
            )
            all_args = [a.arg for a in fn.args.posonlyargs + fn.args.args + fn.args.kwonlyargs]
            self.assertNotIn("only_running", all_args, f"{fn_name} still accepts only_running")

        impl_fn = next(
            node
            for node in tree.body
            if isinstance(node, ast.FunctionDef) and node.name == "_read_snapshots_impl"
        )
        for node in ast.walk(impl_fn):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                self.assertNotIn("status != 'archived'", node.value)

        # Runtime check: read_board_snapshots only returns running tasks; only_running kwarg is gone;
        # revalidate_card_snapshot still reads non-running tasks by task_id.
        self._create_board("runonly")
        running_id, _ = self._seed_manual_running_card("runonly", assignee="worker_a", tenant="t_ro")
        with connect_closing(board="runonly") as conn:
            ready_id = kanban_db.create_task(
                conn,
                title="Ready task",
                assignee="worker_a",
                tenant="t_ro",
                board="runonly",
            )

        snaps = host_board.read_board_snapshots("runonly")
        self.assertEqual([s.task.id for s in snaps], [running_id])

        with self.assertRaises(TypeError):
            host_board.read_board_snapshots("runonly", only_running=False)  # type: ignore[call-arg]
        with self.assertRaises(TypeError):
            host_board.make_snapshot_provider("runonly", only_running=False)  # type: ignore[call-arg]

        reval_ready = host_board.revalidate_card_snapshot("runonly", "t_ro", ready_id)
        self.assertIsNotNone(reval_ready)
        assert reval_ready is not None
        self.assertEqual(reval_ready.task.id, ready_id)
        self.assertEqual(reval_ready.task.status, "ready")

    def test_hsc_n2_verify_board_for_read_wraps_storage_env_override(self) -> None:
        """Env overrides in _verify_board_for_read raise HostBoardError(storage_env_override) chained from HostStorageError."""
        host_board = _import_host_board()
        host_store = _import_host_store()

        self._create_board("rdboard")

        def _open_ro() -> None:
            with host_board.open_readonly_board_connection("rdboard"):
                pass

        entry_points = (
            ("read_board_snapshots", lambda: host_board.read_board_snapshots("rdboard")),
            (
                "revalidate_card_snapshot",
                lambda: host_board.revalidate_card_snapshot("rdboard", "tenant_a", "t_rd_0001"),
            ),
            ("open_readonly_board_connection", _open_ro),
            ("make_snapshot_provider", lambda: host_board.make_snapshot_provider("rdboard")()),
            (
                "make_snapshot_revalidator",
                lambda: host_board.make_snapshot_revalidator(expected_slug="rdboard")(
                    "rdboard", "tenant_a", "t_rd_0001"
                ),
            ),
            (
                "acquire_board_runner_lock",
                lambda: host_board.acquire_board_runner_lock("rdboard", profile="worker_rd"),
            ),
            ("read_runner_record", lambda: host_board.read_runner_record("rdboard")),
        )

        env_cases = (
            ("HERMES_KANBAN_HOME", str(self._root / "alt_home")),
            ("HERMES_KANBAN_DB", str(self._root / "alt.db")),
            ("HERMES_KANBAN_BOARD", "alt_board"),
        )

        for env_var, env_val in env_cases:
            with patch.dict(os.environ, {env_var: env_val}, clear=False):
                for label, call in entry_points:
                    with self.subTest(env_var=env_var, entry_point=label):
                        with self.assertRaises(host_board.HostBoardError) as ctx:
                            call()
                        self.assertNotIsInstance(ctx.exception, host_store.HostStorageError)
                        self.assertEqual(ctx.exception.code, "storage_env_override")
                        self.assertIsInstance(ctx.exception.__cause__, host_store.HostStorageError)

    def test_hsc_n2_verify_board_for_read_oserror_passes_through(self) -> None:
        """OSError raised from check_kanban_storage_root passes through _verify_board_for_read unchanged."""
        host_board = _import_host_board()
        host_store = _import_host_store()

        self._create_board("rdboard_io")
        sentinel = OSError("injected storage root io error")

        def _open_ro() -> None:
            with host_board.open_readonly_board_connection("rdboard_io"):
                pass

        entry_points = (
            ("read_board_snapshots", lambda: host_board.read_board_snapshots("rdboard_io")),
            (
                "revalidate_card_snapshot",
                lambda: host_board.revalidate_card_snapshot("rdboard_io", "tenant_a", "t_rd_0002"),
            ),
            ("open_readonly_board_connection", _open_ro),
            ("make_snapshot_provider", lambda: host_board.make_snapshot_provider("rdboard_io")()),
            (
                "make_snapshot_revalidator",
                lambda: host_board.make_snapshot_revalidator(expected_slug="rdboard_io")(
                    "rdboard_io", "tenant_a", "t_rd_0002"
                ),
            ),
            (
                "acquire_board_runner_lock",
                lambda: host_board.acquire_board_runner_lock("rdboard_io", profile="worker_rd"),
            ),
            ("read_runner_record", lambda: host_board.read_runner_record("rdboard_io")),
        )

        with patch.object(host_store, "check_kanban_storage_root", side_effect=sentinel):
            for label, call in entry_points:
                with self.subTest(entry_point=label):
                    with self.assertRaises(OSError) as ctx:
                        call()
                    self.assertIs(ctx.exception, sentinel)

    def test_hsc_n1_single_chmod_family_call_in_plugin_modules(self) -> None:
        """Across all non-test plugin modules, the sole chmod-family call is os.fchmod(lfd, 0o700) in host_store.open_or_create_leaf_fd."""
        chmod_names = {"chmod", "fchmod", "lchmod"}
        py_files = sorted(
            p
            for p in REPO_ROOT.rglob("*.py")
            if "tests" not in p.relative_to(REPO_ROOT).parts
            and "__pycache__" not in p.relative_to(REPO_ROOT).parts
        )
        rel_names = {p.relative_to(REPO_ROOT).as_posix() for p in py_files}
        self.assertIn("host_board.py", rel_names)
        self.assertIn("host_store.py", rel_names)

        found: list[tuple[str, str, int, ast.Call]] = []

        class _ChmodCallVisitor(ast.NodeVisitor):
            def __init__(self, rel_path: str) -> None:
                self._rel_path = rel_path
                self._scope: list[str] = []

            def visit_ClassDef(self, node: ast.ClassDef) -> None:
                self._scope.append(node.name)
                self.generic_visit(node)
                self._scope.pop()

            def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
                self._scope.append(node.name)
                self.generic_visit(node)
                self._scope.pop()

            def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
                self._scope.append(node.name)
                self.generic_visit(node)
                self._scope.pop()

            def visit_Call(self, node: ast.Call) -> None:
                is_chmod = (
                    isinstance(node.func, ast.Attribute) and node.func.attr in chmod_names
                ) or (
                    isinstance(node.func, ast.Name) and node.func.id in chmod_names
                )
                if is_chmod:
                    found.append((self._rel_path, ".".join(self._scope), node.lineno, node))
                self.generic_visit(node)

        for path in py_files:
            rel_path = path.relative_to(REPO_ROOT).as_posix()
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            _ChmodCallVisitor(rel_path).visit(tree)

        summary = [
            f"{rel}:{line} in {scope or '<module>'}: {ast.unparse(call)}"
            for rel, scope, line, call in found
        ]
        self.assertEqual(len(found), 1, f"Expected exactly 1 chmod-family call, found {summary}")

        rel_path, scope, _lineno, call_node = found[0]
        self.assertEqual(rel_path, "host_store.py")
        self.assertEqual(scope, "open_or_create_leaf_fd")
        self.assertIsInstance(call_node.func, ast.Attribute)
        assert isinstance(call_node.func, ast.Attribute)
        self.assertIsInstance(call_node.func.value, ast.Name)
        assert isinstance(call_node.func.value, ast.Name)
        self.assertEqual(call_node.func.value.id, "os")
        self.assertEqual(call_node.func.attr, "fchmod")
        self.assertEqual(len(call_node.args), 2)
        self.assertEqual(len(call_node.keywords), 0)
        self.assertIsInstance(call_node.args[0], ast.Name)
        assert isinstance(call_node.args[0], ast.Name)
        self.assertEqual(call_node.args[0].id, "lfd")
        self.assertIsInstance(call_node.args[1], ast.Constant)
        assert isinstance(call_node.args[1], ast.Constant)
        self.assertIs(type(call_node.args[1].value), int)
        self.assertEqual(call_node.args[1].value, 0o700)

    def test_hsc_n1_umask_0277_runner_lock_fails_closed_zero_fd_leak(self) -> None:
        """Under umask 0277, acquire_board_runner_lock fails closed with storage_permissions, no runner.json, fd delta 0."""
        host_board = _import_host_board()
        host_store = _import_host_store()

        board_dir = self._create_board("umaskb")
        self.assertTrue(os.path.isdir("/proc/self/fd"))

        prev_umask = os.umask(0o277)
        self.addCleanup(os.umask, prev_umask)
        try:
            fd_before = len(os.listdir("/proc/self/fd"))
            with self.assertRaises(host_board.HostBoardError) as ctx:
                host_board.acquire_board_runner_lock("umaskb", profile="worker_u")
            fd_after = len(os.listdir("/proc/self/fd"))
        finally:
            os.umask(prev_umask)

        self.assertNotIsInstance(ctx.exception, host_store.HostStorageError)
        self.assertEqual(ctx.exception.code, "storage_permissions")
        self.assertFalse((board_dir / "hermes-kanban-manual" / "runner.json").exists())
        self.assertEqual(fd_after - fd_before, 0, f"FD leak detected: before={fd_before} after={fd_after}")


if __name__ == "__main__":
    unittest.main()
