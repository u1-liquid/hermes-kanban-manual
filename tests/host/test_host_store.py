"""Host-adapter storage tests for host_store.py and SQLiteHandoffStore thread safety.

Covers:
- Per-board leaf layout under kanban_home()/kanban/boards/<slug>/hermes-kanban-manual/
- umask 0002 safety: leaf 0700, files including live -journal 0600, core board_dir 0775 untouched
- Pre-existing leaf tightened via fchmod only when st_uid == geteuid()
- Exact lstat set, symlink/hardlink/mode/uid refusals, -journal ENOENT race tolerance
- TOCTOU (st_dev, st_ino) validation after sqlite3.connect
- -wal/-shm sidecar refusal and WAL-mode DB refusal without switching journal mode
- SQLite PRAGMA readbacks (journal_mode=delete, synchronous=2, busy_timeout=5000, foreign_keys=1)
  and sqlite_version recorded in diagnostics / scan-status.json
- Archive, tombstone, re-create, hard delete, board_identity_mismatch, board_archived_or_replaced
- Schema bootstrap under init.lock, schema_version=1 checks, *_schema_mismatch without self-heal
- Env overrides (HERMES_KANBAN_HOME/_DB/_BOARD) and default-root check
- Fail-closed tool/tick error-code mappings
- Thread-safe SQLiteHandoffStore (check_same_thread=False + internal RLock)
- Static check that host_store.py never references forbidden host/storage symbols or fallbacks
"""

from __future__ import annotations

import ast
from contextlib import contextmanager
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
import threading
import unittest
from unittest.mock import patch


REPO_ROOT = Path(__file__).resolve().parents[2]
PKG_NAME = "hermes_kanban_manual_host_store"
FORBIDDEN_SYMBOLS = (
    "plugin_data_dir",
    "plugin_db",
    "open_db",
    "mkdir_under_hermes_home",
    "make_user_dir",
    "kanban_db_connect",
    "apply_wal_with_fallback",
    "plugin_storage",
    "sqlite_util",
    "hermes_dir_acl",
    ".dispatcher.lock",
    ".dispatch.lock",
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


def _import_host_store():
    _load_package()
    return importlib.import_module(f"{PKG_NAME}.host_store")


def _import_handoff():
    _load_package()
    return importlib.import_module(f"{PKG_NAME}.handoff")


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


@contextmanager
def _temporary_umask(mask: int):
    old = os.umask(mask)
    try:
        yield old
    finally:
        os.umask(old)


class HostStoreTests(unittest.TestCase):
    """host_store.py and SQLiteHandoffStore tests in isolated TMPDIR homes."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(dir=_temp_base_dir(), prefix="hoststore_")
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
        for key in ("HERMES_KANBAN_HOME", "HERMES_KANBAN_DB", "HERMES_KANBAN_BOARD", "HERMES_KANBAN_TASK"):
            os.environ.pop(key, None)

        from hermes_constants import reset_hermes_home_key_cache

        reset_hermes_home_key_cache()
        self.addCleanup(reset_hermes_home_key_cache)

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

    def test_board_leaf_0700_files_0600_under_umask_0002(self) -> None:
        """Under umask 0002, leaf is 0700, files incl. live -journal are 0600, core board_dir stays 0775."""
        host_store = _import_host_store()

        with _temporary_umask(0o002):
            board_dir = self._create_board("personal")
            os.chmod(board_dir, 0o775)
            board_mode_before = stat.S_IMODE(os.lstat(board_dir).st_mode)
            self.assertEqual(board_mode_before, 0o775)

            kanban_db_file = board_dir / "kanban.db"
            board_json_file = board_dir / "board.json"
            kanban_digest_before = _sha256_file(kanban_db_file)
            board_json_digest_before = _sha256_file(board_json_file)

            with host_store.open_board_store("personal") as store:
                leaf = store.leaf_dir
                self.assertEqual(leaf, board_dir / "hermes-kanban-manual")
                self.assertEqual(stat.S_IMODE(os.lstat(leaf).st_mode), 0o700)
                self.assertEqual(stat.S_IMODE(os.lstat(board_dir).st_mode), 0o775)

                status_path = store.write_scan_status({"tick_status": "ok"})
                self.assertEqual(status_path, leaf / "scan-status.json")

                for fname in ("ledger.db", "activity.db", "receiver.db", "init.lock", "scan-status.json"):
                    fpath = leaf / fname
                    st = os.lstat(fpath)
                    self.assertTrue(stat.S_ISREG(st.st_mode), fname)
                    self.assertEqual(stat.S_IMODE(st.st_mode), 0o600, f"{fname} mode={oct(st.st_mode)}")
                    self.assertEqual(st.st_nlink, 1, fname)

                # Prove live -journal created by SQLite under umask 0002 gets mode 0600 and passes tick validation.
                assert store.ledger_conn is not None
                store.ledger_conn.execute("BEGIN IMMEDIATE")
                try:
                    store.ledger_conn.execute(
                        "UPDATE ledger_control SET updated_at = 42.0 WHERE singleton_id = 1"
                    )
                    journal_path = leaf / "ledger.db-journal"
                    self.assertTrue(journal_path.exists(), "Expected active rollback journal during uncommitted write")
                    jst = os.lstat(journal_path)
                    self.assertTrue(stat.S_ISREG(jst.st_mode))
                    self.assertEqual(stat.S_IMODE(jst.st_mode), 0o600, f"-journal mode={oct(jst.st_mode)}")
                    self.assertEqual(jst.st_mode & 0o077, 0)
                    store.check_board_identity()
                finally:
                    store.ledger_conn.execute("COMMIT")

                # Verify core files were never modified.
                self.assertEqual(_sha256_file(kanban_db_file), kanban_digest_before)
                self.assertEqual(_sha256_file(board_json_file), board_json_digest_before)
                self.assertEqual(stat.S_IMODE(os.lstat(board_dir).st_mode), 0o775)

    def test_preexisting_leaf_tightened_only_when_owned(self) -> None:
        """fchmod tightens pre-existing leaf to 0700 only when st_uid == geteuid()."""
        host_store = _import_host_store()
        board_dir = self._create_board("personal")
        leaf = board_dir / "hermes-kanban-manual"

        with _temporary_umask(0o002):
            leaf.mkdir(mode=0o775)
            os.chmod(leaf, 0o775)
            self.assertEqual(stat.S_IMODE(os.lstat(leaf).st_mode), 0o775)

            # When not owned by geteuid(), refuse with storage_permissions and never call fchmod.
            real_fstat = os.fstat
            real_euid = os.geteuid()
            board_ino = os.lstat(board_dir).st_ino
            leaf_ino = os.lstat(leaf).st_ino

            def _fake_fstat(fd: int):
                st = real_fstat(fd)
                if st.st_ino == leaf_ino:
                    vals = list(st)
                    vals[4] = real_euid + 1  # st_uid
                    return os.stat_result(vals)
                return st

            with patch("os.fstat", side_effect=_fake_fstat), patch("os.fchmod", wraps=os.fchmod) as spy_fchmod:
                with self.assertRaises(host_store.HostStorageError) as ctx:
                    host_store.open_board_store("personal")
                self.assertEqual(ctx.exception.code, "storage_permissions")
                spy_fchmod.assert_not_called()
            self.assertEqual(stat.S_IMODE(os.lstat(leaf).st_mode), 0o775)

            # When owned by geteuid(), pre-existing 0775 leaf IS tightened to 0700 via fchmod.
            with host_store.open_board_store("personal") as store:
                self.assertEqual(store.board_ino, board_ino)
                self.assertEqual(stat.S_IMODE(os.lstat(leaf).st_mode), 0o700)

    def test_lstat_set_and_permission_refusals(self) -> None:
        """Exact lstat set: board_dir, leaf, files, -journal ENOENT tolerance."""
        host_store = _import_host_store()

        # 1. World-writable board_dir refused (0777).
        b1 = self._create_board("worldwrite")
        os.chmod(b1, 0o777)
        with self.assertRaises(host_store.HostStorageError) as ctx:
            host_store.open_board_store("worldwrite")
        self.assertEqual(ctx.exception.code, "storage_permissions")
        self.assertEqual(stat.S_IMODE(os.lstat(b1).st_mode), 0o777)  # core dir never chmod-ed
        os.chmod(b1, 0o755)

        # 2. Symlink board_dir refused.
        b_real = self._create_board("realboard")
        b_link = b_real.parent / "symboard"
        os.symlink(b_real, b_link)
        with self.assertRaises(host_store.HostStorageError) as ctx:
            host_store.open_board_store("symboard")
        self.assertEqual(ctx.exception.code, "storage_permissions")

        # 3. Symlink leaf refused.
        b_symleaf = self._create_board("symleaf")
        decoy_dir = self._root / "decoy_leaf"
        decoy_dir.mkdir(mode=0o700)
        os.symlink(decoy_dir, b_symleaf / "hermes-kanban-manual")
        with self.assertRaises(host_store.HostStorageError) as ctx:
            host_store.open_board_store("symleaf")
        self.assertEqual(ctx.exception.code, "storage_permissions")

        # 4. Leaf file checks: bad mode, symlink, hardlink, subdir, bad-mode -journal, ENOENT -journal.
        b2 = self._create_board("leafchecks")
        with host_store.open_board_store("leafchecks") as store:
            leaf = store.leaf_dir
        self.assertTrue(leaf.is_dir())

        # 4a. Group-readable file (0640) refused without chmod.
        ledger_path = leaf / "ledger.db"
        os.chmod(ledger_path, 0o640)
        with self.assertRaises(host_store.HostStorageError) as ctx:
            host_store.open_board_store("leafchecks")
        self.assertEqual(ctx.exception.code, "storage_permissions")
        self.assertEqual(stat.S_IMODE(os.lstat(ledger_path).st_mode), 0o640)
        os.chmod(ledger_path, 0o600)

        # 4b. Hard link (st_nlink > 1) refused.
        hardlink_path = self._root / "ledger_hardlink.db"
        os.link(ledger_path, hardlink_path)
        try:
            with self.assertRaises(host_store.HostStorageError) as ctx:
                host_store.open_board_store("leafchecks")
            self.assertEqual(ctx.exception.code, "storage_permissions")
        finally:
            hardlink_path.unlink()

        # 4c. Symlink inside leaf refused.
        extra_link = leaf / "stray.link"
        os.symlink(ledger_path, extra_link)
        try:
            with self.assertRaises(host_store.HostStorageError) as ctx:
                host_store.open_board_store("leafchecks")
            self.assertEqual(ctx.exception.code, "storage_permissions")
        finally:
            extra_link.unlink()

        # 4d. Subdirectory inside leaf refused.
        extra_sub = leaf / "subdir"
        extra_sub.mkdir(mode=0o700)
        try:
            with self.assertRaises(host_store.HostStorageError) as ctx:
                host_store.open_board_store("leafchecks")
            self.assertEqual(ctx.exception.code, "storage_permissions")
        finally:
            extra_sub.rmdir()

        # 4e. Permissive -journal file refused.
        bad_journal = leaf / "ledger.db-journal"
        bad_journal.write_bytes(b"")
        os.chmod(bad_journal, 0o644)
        try:
            with self.assertRaises(host_store.HostStorageError) as ctx:
                host_store.open_board_store("leafchecks")
            self.assertEqual(ctx.exception.code, "storage_permissions")
        finally:
            bad_journal.unlink()

        # 4f. -journal disappearing (ENOENT) between listing and lstat is tolerated.
        real_listdir = os.listdir
        real_lstat = os.lstat

        def _listdir_with_vanishing_journal(path):
            entries = list(real_listdir(path))
            if "ledger.db" in entries and "ledger.db-journal" not in entries:
                entries.append("ledger.db-journal")
            return entries

        def _lstat_vanishing_journal(path, *args, **kwargs):
            if os.fspath(path).endswith("ledger.db-journal"):
                raise FileNotFoundError(2, "No such file or directory", os.fspath(path))
            return real_lstat(path, *args, **kwargs)

        with (
            patch("os.listdir", side_effect=_listdir_with_vanishing_journal),
            patch("os.lstat", side_effect=_lstat_vanishing_journal),
        ):
            with host_store.open_board_store("leafchecks") as store:
                store.check_board_identity()

    def test_vanishing_scan_status_tmp_enoent_tolerated(self) -> None:
        """ENOENT on plugin's own .scan-status.<16hex>.tmp between listdir and lstat is tolerated."""
        host_store = _import_host_store()
        self._create_board("tmpvanish")
        with host_store.open_board_store("tmpvanish"):
            pass

        tmp_name = ".scan-status.0123456789abcdef.tmp"
        real_listdir = os.listdir
        real_lstat = os.lstat

        def _listdir_with_vanishing_tmp(path):
            entries = list(real_listdir(path))
            if "ledger.db" in entries and tmp_name not in entries:
                entries.append(tmp_name)
            return entries

        def _lstat_vanishing_tmp(path, *args, **kwargs):
            if os.fspath(path) == tmp_name:
                raise FileNotFoundError(2, "No such file or directory", os.fspath(path))
            return real_lstat(path, *args, **kwargs)

        with (
            patch("os.listdir", side_effect=_listdir_with_vanishing_tmp),
            patch("os.lstat", side_effect=_lstat_vanishing_tmp),
        ):
            with host_store.open_board_store("tmpvanish") as store:
                store.check_board_identity()

    def test_vanishing_runner_tmp_enoent_tolerated(self) -> None:
        """ENOENT on .runner.<16hex>.tmp between listdir and lstat is tolerated."""
        host_store = _import_host_store()
        self._create_board("runnertmpvanish")
        with host_store.open_board_store("runnertmpvanish"):
            pass

        tmp_name = ".runner.0123456789abcdef.tmp"
        real_listdir = os.listdir
        real_lstat = os.lstat

        def _listdir_with_vanishing_tmp(path):
            entries = list(real_listdir(path))
            if "ledger.db" in entries and tmp_name not in entries:
                entries.append(tmp_name)
            return entries

        def _lstat_vanishing_tmp(path, *args, **kwargs):
            if os.fspath(path) == tmp_name:
                raise FileNotFoundError(2, "No such file or directory", os.fspath(path))
            return real_lstat(path, *args, **kwargs)

        with (
            patch("os.listdir", side_effect=_listdir_with_vanishing_tmp),
            patch("os.lstat", side_effect=_lstat_vanishing_tmp),
        ):
            with host_store.open_board_store("runnertmpvanish") as store:
                store.check_board_identity()

    def test_nonmatching_vanishing_name_and_present_stray_tmp_refused(self) -> None:
        """Non-matching vanishing names raise storage_permissions; present stray tmp gets full lstat checks."""
        host_store = _import_host_store()
        self._create_board("tmpctrl")
        with host_store.open_board_store("tmpctrl") as store:
            leaf = store.leaf_dir

        # Present stray scan-status tmp file still gets full lstat permission checks.
        stray_tmp = leaf / ".scan-status.0123456789abcdef.tmp"
        stray_tmp.write_bytes(b"{}")
        os.chmod(stray_tmp, 0o644)
        try:
            with self.assertRaises(host_store.HostStorageError) as ctx:
                host_store.open_board_store("tmpctrl")
            self.assertEqual(ctx.exception.code, "storage_permissions")
        finally:
            stray_tmp.unlink()

        # Present stray matching .runner.<16hex>.tmp still gets full lstat checks (mode, hardlink, symlink).
        stray_runner = leaf / ".runner.0123456789abcdef.tmp"
        stray_runner.write_bytes(b"{}")
        os.chmod(stray_runner, 0o644)
        try:
            with self.assertRaises(host_store.HostStorageError) as ctx:
                host_store.open_board_store("tmpctrl")
            self.assertEqual(ctx.exception.code, "storage_permissions")
        finally:
            stray_runner.unlink()

        stray_runner.write_bytes(b"{}")
        os.chmod(stray_runner, 0o600)
        hardlink_runner = self._root / "runner_tmp_hardlink"
        os.link(stray_runner, hardlink_runner)
        try:
            with self.assertRaises(host_store.HostStorageError) as ctx:
                host_store.open_board_store("tmpctrl")
            self.assertEqual(ctx.exception.code, "storage_permissions")
        finally:
            hardlink_runner.unlink()
            stray_runner.unlink()

        os.symlink(leaf / "ledger.db", stray_runner)
        try:
            with self.assertRaises(host_store.HostStorageError) as ctx:
                host_store.open_board_store("tmpctrl")
            self.assertEqual(ctx.exception.code, "storage_permissions")
        finally:
            stray_runner.unlink()

        # Present valid 0600 regular .runner.<16hex>.tmp passes lstat checks (proves lstat check runs, not blanket rejection).
        stray_runner.write_bytes(b"{}")
        os.chmod(stray_runner, 0o600)
        try:
            with host_store.open_board_store("tmpctrl") as store:
                store.check_board_identity()
        finally:
            stray_runner.unlink()

        # Non-matching vanishing names between listdir and lstat must still raise storage_permissions.
        real_listdir = os.listdir
        real_lstat = os.lstat
        for bad_name in (
            ".scan-status.short.tmp",
            ".scan-status.0123456789ABCDEF.tmp",
            ".scan-status.0123456789abcdef.tmp.bak",
            ".scan-status.0123456789abcde.tmp",
            ".scan-status.0123456789abcdef0.tmp",
            "x.scan-status.0123456789abcdef.tmp",
            ".scan-status.0123456789abcdef.tmp\n",
            "_scan-status.0123456789abcdef.tmp",
            ".runner.tmp",
            ".runner.short.tmp",
            ".runner.0123456789abcde.tmp",
            ".runner.0123456789abcdef0.tmp",
            ".runner.0123456789ABCDEF.tmp",
            ".runner.0123456789abcdeg.tmp",
            "x.runner.0123456789abcdef.tmp",
            ".runner.0123456789abcdef.tmp.bak",
            ".runner.0123456789abcdef.tmp\n",
            "_runner.0123456789abcdef.tmp",
            ".runner_0123456789abcdef.tmp",
            ".runner.0123456789abcdef_tmp",
            "runner.json",
            "stray.tmp",
        ):
            def _listdir_with_bad(path, _name=bad_name):
                entries = list(real_listdir(path))
                if "ledger.db" in entries and _name not in entries:
                    entries.append(_name)
                return entries

            def _lstat_with_bad(path, *args, _name=bad_name, **kwargs):
                if os.fspath(path) == _name:
                    raise FileNotFoundError(2, "No such file or directory", os.fspath(path))
                return real_lstat(path, *args, **kwargs)

            with (
                patch("os.listdir", side_effect=_listdir_with_bad),
                patch("os.lstat", side_effect=_lstat_with_bad),
            ):
                with self.assertRaises(host_store.HostStorageError) as ctx:
                    host_store.open_board_store("tmpctrl")
                self.assertEqual(ctx.exception.code, "storage_permissions", bad_name)

    def test_toctou_inode_swap_closes_connection_and_refuses(self) -> None:
        """TOCTOU close: swapping DB inode between pre-lstat and sqlite3.connect closes conn and fails closed."""
        host_store = _import_host_store()
        board_dir = self._create_board("toctou")
        with host_store.open_board_store("toctou") as store:
            ledger_path = store.leaf_dir / "ledger.db"

        real_connect = sqlite3.connect
        opened_conns: list[sqlite3.Connection] = []
        swapped = [False]

        def _swapping_connect(database, *args, **kwargs):
            if not swapped[0] and Path(os.fspath(database)) == ledger_path:
                swapped[0] = True
                replacement = ledger_path.with_name("ledger_swap.tmp")
                fd = os.open(replacement, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
                os.close(fd)
                os.replace(replacement, ledger_path)
            conn = real_connect(database, *args, **kwargs)
            opened_conns.append(conn)
            return conn

        with patch("sqlite3.connect", side_effect=_swapping_connect):
            with self.assertRaises(host_store.HostStorageError) as ctx:
                host_store.open_board_store("toctou")
        self.assertEqual(ctx.exception.code, "storage_permissions")
        self.assertTrue(swapped[0])
        self.assertTrue(opened_conns)
        # Verify the opened connection was closed on TOCTOU refusal.
        for conn in opened_conns:
            with self.assertRaises(sqlite3.ProgrammingError):
                conn.execute("SELECT 1")

    def test_wal_and_shm_sidecars_and_wal_mode_db_refused_without_switching(self) -> None:
        """-wal/-shm sidecars and WAL-mode DBs are refused with storage_journal_mode and never switched."""
        host_store = _import_host_store()
        board_dir = self._create_board("walcheck")
        with host_store.open_board_store("walcheck") as store:
            leaf = store.leaf_dir

        # 1. Presence of -wal sidecar refused.
        wal_sidecar = leaf / "ledger.db-wal"
        fd = os.open(wal_sidecar, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.close(fd)
        try:
            with self.assertRaises(host_store.HostStorageError) as ctx:
                host_store.open_board_store("walcheck")
            self.assertEqual(ctx.exception.code, "storage_journal_mode")
        finally:
            wal_sidecar.unlink()

        # 2. Presence of -shm sidecar refused.
        shm_sidecar = leaf / "activity.db-shm"
        fd = os.open(shm_sidecar, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.close(fd)
        try:
            with self.assertRaises(host_store.HostStorageError) as ctx:
                host_store.open_board_store("walcheck")
            self.assertEqual(ctx.exception.code, "storage_journal_mode")
        finally:
            shm_sidecar.unlink()

        # 3. Existing WAL-mode DB file refused without switching it to DELETE.
        receiver_path = leaf / "receiver.db"
        wconn = sqlite3.connect(str(receiver_path))
        try:
            mode = wconn.execute("PRAGMA journal_mode=WAL").fetchone()[0]
            self.assertEqual(str(mode).lower(), "wal")
            wconn.execute(
                "INSERT INTO seen_checks(nonce, loc, assignee, session_id, first_seen, expires_at) "
                "VALUES ('n1', 'l1', 'rory', 's1', 1, 901)"
            )
            wconn.commit()
        finally:
            wconn.close()
        # Even after clean close removes sidecars, DB header still records WAL mode.
        self.assertFalse((leaf / "receiver.db-wal").exists())
        self.assertFalse((leaf / "receiver.db-shm").exists())

        with self.assertRaises(host_store.HostStorageError) as ctx:
            host_store.open_board_store("walcheck")
        self.assertEqual(ctx.exception.code, "storage_journal_mode")

        # Confirm host_store NEVER downgraded the WAL file.
        check_conn = sqlite3.connect(str(receiver_path))
        try:
            after_mode = check_conn.execute("PRAGMA journal_mode").fetchone()[0]
            self.assertEqual(str(after_mode).lower(), "wal")
        finally:
            check_conn.close()

    def test_sqlite_pragmas_readbacks_and_diagnostics(self) -> None:
        """journal_mode=delete, synchronous=2, busy_timeout=5000, foreign_keys=1 readbacks and sqlite_version in diagnostics."""
        host_store = _import_host_store()
        self._create_board("pragmas")

        with host_store.open_board_store("pragmas") as store:
            self.assertEqual(store.sqlite_version, sqlite3.sqlite_version)
            for db_name in ("ledger", "activity", "receiver"):
                rb = store.pragmas[db_name]
                self.assertEqual(rb.sqlite_version, sqlite3.sqlite_version)
                self.assertEqual(rb.journal_mode, "delete")
                self.assertEqual(rb.synchronous, 2)
                self.assertEqual(rb.busy_timeout, 5000)
                self.assertEqual(rb.foreign_keys, 1)

            diag = store.diagnostics()
            self.assertEqual(diag["sqlite_version"], sqlite3.sqlite_version)
            self.assertEqual(diag["board"], "pragmas")
            for db_name in ("ledger", "activity", "receiver"):
                self.assertEqual(diag["pragmas"][db_name]["journal_mode"], "delete")
                self.assertEqual(diag["pragmas"][db_name]["synchronous"], 2)
                self.assertEqual(diag["pragmas"][db_name]["busy_timeout"], 5000)
                self.assertEqual(diag["pragmas"][db_name]["foreign_keys"], 1)

            status_file = store.write_scan_status({"last_result": "ok"})
            parsed = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(parsed["sqlite_version"], sqlite3.sqlite_version)
            self.assertEqual(parsed["pragmas"]["ledger"]["journal_mode"], "delete")
            self.assertEqual(parsed["pragmas"]["ledger"]["synchronous"], 2)
            self.assertEqual(parsed["pragmas"]["ledger"]["busy_timeout"], 5000)
            self.assertEqual(parsed["pragmas"]["ledger"]["foreign_keys"], 1)
            self.assertEqual(parsed["last_result"], "ok")

        # Verify pragma readback mismatch fails closed and closes the connection.
        class _FakeBadPragmaConn:
            def __init__(self, real_conn: sqlite3.Connection) -> None:
                self._real = real_conn
                self.closed = False

            def execute(self, sql: str, *args, **kwargs):
                if sql.strip().upper() == "PRAGMA FOREIGN_KEYS":
                    cur = self._real.execute("SELECT 0")
                    return cur
                return self._real.execute(sql, *args, **kwargs)

            def close(self) -> None:
                self.closed = True
                self._real.close()

            def __getattr__(self, name: str):
                return getattr(self._real, name)

        real_connect = sqlite3.connect
        wrapped: list[_FakeBadPragmaConn] = []

        def _bad_pragma_connect(*args, **kwargs):
            fc = _FakeBadPragmaConn(real_connect(*args, **kwargs))
            wrapped.append(fc)
            return fc

        with patch("sqlite3.connect", side_effect=_bad_pragma_connect):
            with self.assertRaises(host_store.HostStorageError) as ctx:
                host_store.open_board_store("pragmas")
        self.assertEqual(ctx.exception.code, "storage_pragma_mismatch")
        self.assertTrue(wrapped)
        self.assertTrue(all(w.closed for w in wrapped))

    def test_archive_tombstone_recreate_hard_delete_and_identity_checks(self) -> None:
        """Archive moves leaf & leaves tombstone; re-create gets fresh leaf; stale meta -> board_identity_mismatch; hard delete & dir change -> board_archived_or_replaced."""
        from hermes_cli import kanban_db_boards

        host_store = _import_host_store()
        board_dir = self._create_board("lifecycle")
        store = host_store.open_board_store("lifecycle")
        self.addCleanup(store.close)
        old_created_at = store.board_created_at
        old_leaf_path = store.leaf_dir
        self.assertTrue(old_leaf_path.is_dir())

        # 1. Archive board: leaf moves with archive; tombstone has archived=True and no leaf.
        arch_info = kanban_db_boards.remove_board("lifecycle", archive=True)
        archived_dir = Path(arch_info["new_path"])
        self.assertTrue((archived_dir / "hermes-kanban-manual" / "ledger.db").is_file())
        self.assertFalse((board_dir / "hermes-kanban-manual").exists())

        # Existing open store detects dir identity change / archive, closes connections, reports board_archived_or_replaced.
        with self.assertRaises(host_store.HostStorageError) as ctx:
            store.check_board_identity()
        self.assertEqual(ctx.exception.code, "board_archived_or_replaced")
        self.assertIsNone(store.ledger_conn)
        self.assertIsNone(store.activity_store)
        self.assertIsNone(store.receiver_conn)

        # Fresh open against archived tombstone returns board_archived and MUST NOT mkdir leaf.
        with self.assertRaises(host_store.HostStorageError) as ctx:
            host_store.open_board_store("lifecycle")
        self.assertEqual(ctx.exception.code, "board_archived")
        self.assertFalse((board_dir / "hermes-kanban-manual").exists())

        # 2. Re-create board at same slug -> fresh leaf works and records board.json.created_at.
        kanban_db_boards.create_board("lifecycle")
        expected_recreated_at = json.loads((board_dir / "board.json").read_text(encoding="utf-8"))["created_at"]
        with host_store.open_board_store("lifecycle") as recreated:
            self.assertEqual(recreated.board_created_at, expected_recreated_at)
            self.assertTrue((board_dir / "hermes-kanban-manual" / "ledger.db").is_file())

        # 3. Restoring an old leaf with mismatched board_created_at -> board_identity_mismatch.
        ledger_path = board_dir / "hermes-kanban-manual" / "ledger.db"
        mconn = sqlite3.connect(str(ledger_path))
        try:
            mconn.execute(
                "UPDATE kmw_board_meta SET board_created_at = ? WHERE singleton_id = 1",
                (expected_recreated_at - 100,),
            )
            mconn.commit()
        finally:
            mconn.close()

        with self.assertRaises(host_store.HostStorageError) as ctx:
            host_store.open_board_store("lifecycle")
        self.assertEqual(ctx.exception.code, "board_identity_mismatch")

        # 4. Hard delete removes board + leaf; open handle reports board_archived_or_replaced; fresh open reports board_unavailable with no mkdir.
        b_del = self._create_board("harddel")
        store_del = host_store.open_board_store("harddel")
        self.addCleanup(store_del.close)
        kanban_db_boards.remove_board("harddel", archive=False)
        self.assertFalse(b_del.exists())

        with self.assertRaises(host_store.HostStorageError) as ctx:
            store_del.check_board_identity()
        self.assertEqual(ctx.exception.code, "board_archived_or_replaced")
        self.assertIsNone(store_del.ledger_conn)

        with self.assertRaises(host_store.HostStorageError) as ctx:
            host_store.open_board_store("harddel")
        self.assertEqual(ctx.exception.code, "board_unavailable")
        self.assertFalse(b_del.exists())

    def test_tick_board_json_created_at_change_raises_board_archived_or_replaced(self) -> None:
        """Changing board.json created_at after open (same dir inode) triggers board_archived_or_replaced on check_board_identity."""
        host_store = _import_host_store()
        board_dir = self._create_board("createdtick")
        store = host_store.open_board_store("createdtick")
        self.addCleanup(store.close)

        store.check_board_identity()
        board_json_path = board_dir / "board.json"
        meta = json.loads(board_json_path.read_text(encoding="utf-8"))
        meta["created_at"] = store.board_created_at + 1
        board_json_path.write_text(json.dumps(meta), encoding="utf-8")

        with self.assertRaises(host_store.HostStorageError) as ctx:
            store.check_board_identity()
        self.assertEqual(ctx.exception.code, "board_archived_or_replaced")
        self.assertIsNone(store.ledger_conn)
        self.assertIsNone(store.activity_store)
        self.assertIsNone(store.receiver_conn)

    def test_schema_bootstrap_and_mismatch_refusals_never_self_heal(self) -> None:
        """Schema bootstrap under init.lock; schema_version=1; partial or mismatched schemas refuse with *_schema_mismatch without self-healing."""
        host_store = _import_host_store()
        board_dir = self._create_board("schemacheck")

        # Invalid & default slugs refused.
        for bad_slug in ("default", "", "../escape", "BadCaps", "a/b"):
            with self.assertRaises(host_store.HostStorageError) as ctx:
                host_store.open_board_store(bad_slug)
            self.assertEqual(ctx.exception.code, "board_unavailable", bad_slug)

        # Pristine bootstrap + reopen preserves data.
        with host_store.open_board_store("schemacheck") as store:
            leaf = store.leaf_dir
            assert store.receiver_conn is not None
            store.receiver_conn.execute(
                "INSERT INTO seen_checks(nonce, loc, assignee, session_id, first_seen, expires_at) "
                "VALUES ('abc', 'loc1', 'rory', 'sess1', 100, 1000)"
            )
            store.receiver_conn.commit()
            assert store.activity_store is not None
            store.activity_store.seed_task(
                board_id="schemacheck",
                tenant_id="personal",
                task_id="t_1234",
                current_manual_run_id=1,
                owner_id="rory",
                status="running",
            )

        with host_store.open_board_store("schemacheck") as store2:
            assert store2.receiver_conn is not None
            row = store2.receiver_conn.execute(
                "SELECT nonce, loc, assignee, session_id, first_seen, expires_at FROM seen_checks WHERE nonce='abc'"
            ).fetchone()
            self.assertIsNotNone(row)
            assert store2.activity_store is not None
            snap = store2.activity_store.get_task_snapshot(
                board_id="schemacheck", tenant_id="personal", task_id="t_1234"
            )
            self.assertEqual(snap.owner_id, "rory")

        # Ledger: wrong schema_version -> ledger_schema_mismatch (no self-heal).
        c = sqlite3.connect(str(leaf / "ledger.db"))
        try:
            c.execute("UPDATE kmw_board_meta SET schema_version = 2 WHERE singleton_id = 1")
            c.commit()
        finally:
            c.close()
        with self.assertRaises(host_store.HostStorageError) as ctx:
            host_store.open_board_store("schemacheck", open_activity=False, open_receiver=False)
        self.assertEqual(ctx.exception.code, "ledger_schema_mismatch")
        c = sqlite3.connect(str(leaf / "ledger.db"))
        try:
            self.assertEqual(c.execute("SELECT schema_version FROM kmw_board_meta").fetchone()[0], 2)
            c.execute("UPDATE kmw_board_meta SET schema_version = 1 WHERE singleton_id = 1")
            c.execute("DROP TABLE episodes")
            c.commit()
        finally:
            c.close()
        with self.assertRaises(host_store.HostStorageError) as ctx:
            host_store.open_board_store("schemacheck", open_activity=False, open_receiver=False)
        self.assertEqual(ctx.exception.code, "ledger_schema_mismatch")
        # Confirm missing table was NOT recreated (never self-heal).
        c = sqlite3.connect(str(leaf / "ledger.db"))
        try:
            tables = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            self.assertNotIn("episodes", tables)
        finally:
            c.close()

        # Activity: wrong schema_version & dropped table -> activity_schema_mismatch (never self-heal).
        c = sqlite3.connect(str(leaf / "activity.db"))
        try:
            c.execute("UPDATE kmw_activity_meta SET schema_version = 99 WHERE singleton_id = 1")
            c.commit()
        finally:
            c.close()
        with self.assertRaises(host_store.HostStorageError) as ctx:
            host_store.open_board_store("schemacheck", open_ledger=False, open_receiver=False)
        self.assertEqual(ctx.exception.code, "activity_schema_mismatch")
        c = sqlite3.connect(str(leaf / "activity.db"))
        try:
            c.execute("UPDATE kmw_activity_meta SET schema_version = 1 WHERE singleton_id = 1")
            c.execute("DROP TABLE sender_scan_state")
            c.commit()
        finally:
            c.close()
        with self.assertRaises(host_store.HostStorageError) as ctx:
            host_store.open_board_store("schemacheck", open_ledger=False, open_receiver=False)
        self.assertEqual(ctx.exception.code, "activity_schema_mismatch")
        c = sqlite3.connect(str(leaf / "activity.db"))
        try:
            tables = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            self.assertNotIn("sender_scan_state", tables)
        finally:
            c.close()

        # Receiver: wrong schema_version & dropped table -> receiver_schema_mismatch (never self-heal).
        c = sqlite3.connect(str(leaf / "receiver.db"))
        try:
            c.execute("UPDATE kmw_receiver_meta SET schema_version = 3 WHERE singleton_id = 1")
            c.commit()
        finally:
            c.close()
        with self.assertRaises(host_store.HostStorageError) as ctx:
            host_store.open_board_store("schemacheck", open_ledger=False, open_activity=False)
        self.assertEqual(ctx.exception.code, "receiver_schema_mismatch")
        c = sqlite3.connect(str(leaf / "receiver.db"))
        try:
            c.execute("UPDATE kmw_receiver_meta SET schema_version = 1 WHERE singleton_id = 1")
            c.execute("DROP TABLE seen_checks")
            c.commit()
        finally:
            c.close()
        with self.assertRaises(host_store.HostStorageError) as ctx:
            host_store.open_board_store("schemacheck", open_ledger=False, open_activity=False)
        self.assertEqual(ctx.exception.code, "receiver_schema_mismatch")
        c = sqlite3.connect(str(leaf / "receiver.db"))
        try:
            tables = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            self.assertNotIn("seen_checks", tables)
        finally:
            c.close()

    def test_storage_env_override_and_default_root_refusals(self) -> None:
        """HERMES_KANBAN_HOME/_DB/_BOARD refuse with storage_env_override; kanban_home() must match get_default_hermes_root()."""
        from hermes_cli import kanban_db

        host_store = _import_host_store()
        self._create_board("envcheck")

        for env_var, value in (
            ("HERMES_KANBAN_HOME", str(self._root / "alt_home")),
            ("HERMES_KANBAN_DB", str(self._root / "alt.db")),
            ("HERMES_KANBAN_BOARD", "envcheck"),
        ):
            with patch.dict(os.environ, {env_var: value}, clear=False):
                with self.assertRaises(host_store.HostStorageError) as ctx:
                    host_store.open_board_store("envcheck")
                self.assertEqual(ctx.exception.code, "storage_env_override", env_var)

        # Diverging kanban_home() even without env vars fails with storage_env_override.
        other_root = self._root / "other_root"
        other_root.mkdir(mode=0o700)
        with patch.object(kanban_db, "kanban_home", return_value=other_root):
            with self.assertRaises(host_store.HostStorageError) as ctx:
                host_store.open_board_store("envcheck")
            self.assertEqual(ctx.exception.code, "storage_env_override")

    def test_fail_closed_error_code_mappings(self) -> None:
        """Fail-closed: storage/permission/journal/identity/schema errors map to storage_unavailable for tools and ledger/snapshot/activity errors for ticks."""
        host_store = _import_host_store()

        cases = (
            ("storage_env_override", "board", "storage_unavailable", "snapshot_unavailable"),
            ("board_unavailable", "board", "storage_unavailable", "snapshot_unavailable"),
            ("board_archived", "board", "storage_unavailable", "snapshot_unavailable"),
            ("board_archived_or_replaced", "board", "storage_unavailable", "snapshot_unavailable"),
            ("storage_permissions", "storage", "storage_unavailable", "ledger_error"),
            ("storage_journal_mode", "ledger", "storage_unavailable", "ledger_error"),
            ("board_identity_mismatch", "ledger", "storage_unavailable", "ledger_error"),
            ("ledger_schema_mismatch", "ledger", "storage_unavailable", "ledger_error"),
            ("activity_schema_mismatch", "activity", "storage_unavailable", "activity_store_error"),
            ("receiver_schema_mismatch", "receiver", "storage_unavailable", "ledger_error"),
        )
        for code, kind, expected_tool, expected_tick in cases:
            err = host_store.HostStorageError(code, f"detail for {code}", store_kind=kind)
            self.assertEqual(err.code, code)
            self.assertEqual(err.tool_error_code, expected_tool)
            self.assertEqual(err.tick_error_code, expected_tick)

    def test_sqlite_handoff_store_thread_safe(self) -> None:
        """SQLiteHandoffStore supports concurrent cross-thread use via check_same_thread=False + internal RLock."""
        handoff = _import_handoff()
        db_path = self._root / "threaded_handoff.db"
        store = handoff.SQLiteHandoffStore(db_path)
        self.addCleanup(store.close)

        store.seed_task(
            board_id="personal",
            tenant_id="personal",
            task_id="t_4a1b2c01",
            current_manual_run_id=242,
            owner_id="rory",
            status="running",
            claim_token="manual:rory",
            eligible_recipients=("rebecca",),
        )
        clock = handoff.SyntheticClock(1_700_000_000)
        svc = handoff.OfflineHandoffService(store, clock)
        ctx = handoff.PrincipalContext(
            principal_id="rory",
            scope=handoff.Scope(
                board_id="personal",
                tenant_id="personal",
                task_id="t_4a1b2c01",
                manual_run_id=242,
            ),
            grants=frozenset({handoff.GRANT_PROGRESS_WRITE}),
        )

        errors: list[BaseException] = []
        barrier = threading.Barrier(4)

        def _worker(tid: int) -> None:
            try:
                barrier.wait(timeout=5.0)
                for i in range(10):
                    res = svc.record_progress(ctx, evidence=f"thread-{tid}-step-{i}")
                    self.assertTrue(res.advanced)
                    snap = store.get_task_snapshot(
                        board_id="personal", tenant_id="personal", task_id="t_4a1b2c01"
                    )
                    self.assertEqual(snap.owner_id, "rory")
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=_worker, args=(idx,)) for idx in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=15.0)
            self.assertFalse(t.is_alive())

        self.assertEqual(errors, [])
        final_snap = store.get_task_snapshot(
            board_id="personal", tenant_id="personal", task_id="t_4a1b2c01"
        )
        self.assertEqual(final_snap.progress_seq, 40)

        # Also verify host_store-opened activity_store works across threads.
        host_store = _import_host_store()
        self._create_board("threaded")
        with host_store.open_board_store("threaded") as bstore:
            assert bstore.activity_store is not None
            bstore.activity_store.seed_task(
                board_id="threaded",
                tenant_id="personal",
                task_id="t_4a1b2c01",
                current_manual_run_id=1,
                owner_id="rory",
                status="running",
            )
            cross_errors: list[BaseException] = []

            def _reader() -> None:
                try:
                    snap = bstore.activity_store.get_task_snapshot(
                        board_id="threaded", tenant_id="personal", task_id="t_4a1b2c01"
                    )
                    self.assertEqual(snap.owner_id, "rory")
                except BaseException as exc:  # pragma: no cover
                    cross_errors.append(exc)

            t = threading.Thread(target=_reader)
            t.start()
            t.join(timeout=5.0)
            self.assertEqual(cross_errors, [])

    def test_static_host_store_forbids_unsafe_symbols_and_imports(self) -> None:
        """host_store.py never references forbidden symbols, WAL switches, or __package__ fallback."""
        host_store = _import_host_store()
        source_path = Path(host_store.__file__).resolve()
        self.assertEqual(source_path, REPO_ROOT / "host_store.py")
        source = source_path.read_text(encoding="utf-8")

        for sym in FORBIDDEN_SYMBOLS:
            self.assertNotIn(sym, source, f"Forbidden symbol {sym!r} found in host_store.py")

        self.assertNotIn("if __package__", source, "New module must use package-relative imports only")
        self.assertNotIn("journal_mode=", source.lower().replace(" ", ""), "Never assign PRAGMA journal_mode")

        tree = ast.parse(source, filename=str(source_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    for sym in FORBIDDEN_SYMBOLS:
                        self.assertNotIn(sym, alias.name)
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                for sym in FORBIDDEN_SYMBOLS:
                    self.assertNotIn(sym, mod)
                for alias in node.names:
                    self.assertNotIn(alias.name, FORBIDDEN_SYMBOLS)
            elif isinstance(node, ast.Attribute):
                self.assertNotIn(node.attr, FORBIDDEN_SYMBOLS)
            elif isinstance(node, ast.Name):
                self.assertNotIn(node.id, FORBIDDEN_SYMBOLS)

    def test_executed_host_store_never_calls_forbidden_host_storage_helpers(self) -> None:
        """Executed detector proving forbidden host storage helpers are never called across pristine open, reopen, check_board_identity, and write_scan_status."""
        from hermes_cli import kanban_db_connect
        from plugins import plugin_storage
        import sqlite_support

        host_store = _import_host_store()
        self._create_board("forbidexec")

        with (
            patch.object(
                kanban_db_connect,
                "connect",
                side_effect=AssertionError("kanban_db_connect.connect must not be called"),
            ) as spy_kanban_connect,
            patch.object(
                sqlite_support,
                "apply_wal_with_fallback",
                side_effect=AssertionError("sqlite_support.apply_wal_with_fallback must not be called"),
            ) as spy_apply_wal,
            patch.object(
                sqlite_support,
                "open_db",
                side_effect=AssertionError("sqlite_support.open_db must not be called"),
            ) as spy_open_db,
            patch.object(
                plugin_storage,
                "plugin_data_dir",
                side_effect=AssertionError("plugin_storage.plugin_data_dir must not be called"),
            ) as spy_plugin_data_dir,
            patch.object(
                plugin_storage,
                "plugin_db",
                side_effect=AssertionError("plugin_storage.plugin_db must not be called"),
            ) as spy_plugin_db,
        ):
            with host_store.open_board_store("forbidexec") as store:
                store.check_board_identity()
                status_path = store.write_scan_status({"phase": "pristine"})
                self.assertTrue(status_path.is_file())

            with host_store.open_board_store("forbidexec") as store:
                store.check_board_identity()
                status_path = store.write_scan_status({"phase": "reopen"})
                self.assertTrue(status_path.is_file())

        for spy in (
            spy_kanban_connect,
            spy_apply_wal,
            spy_open_db,
            spy_plugin_data_dir,
            spy_plugin_db,
        ):
            spy.assert_not_called()
            self.assertEqual(spy.call_count, 0)

    def test_public_board_and_leaf_validators_exposed(self) -> None:
        """host_store owns and exposes public board/leaf validation helpers."""
        host_store = _import_host_store()

        for name in (
            "BOARD_SLUG_RE",
            "o_cloexec",
            "o_nofollow",
            "o_directory",
            "validate_board_slug",
            "open_board_dir_fd",
            "read_board_json_strict",
            "open_or_create_leaf_fd",
            "ensure_leaf_file_0600",
        ):
            self.assertTrue(hasattr(host_store, name), f"host_store missing public helper {name!r}")

        self.assertEqual(host_store.validate_board_slug("alpha_1"), "alpha_1")
        with self.assertRaises(host_store.HostStorageError) as ctx:
            host_store.validate_board_slug("default")
        self.assertEqual(ctx.exception.code, "board_unavailable")

        bdir = self._create_board("pubhelper")
        bfd, bst = host_store.open_board_dir_fd(bdir)
        try:
            self.assertTrue(stat.S_ISDIR(bst.st_mode))
            meta = host_store.read_board_json_strict(bfd, "pubhelper")
            self.assertIs(meta["archived"], False)
            lfd, lst = host_store.open_or_create_leaf_fd(bfd, create=True)
            try:
                self.assertEqual(stat.S_IMODE(lst.st_mode), 0o700)
                host_store.ensure_leaf_file_0600(lfd, "probe.lock")
                pst = os.lstat("probe.lock", dir_fd=lfd)
                self.assertEqual(stat.S_IMODE(pst.st_mode), 0o600)
            finally:
                os.close(lfd)
        finally:
            os.close(bfd)


if __name__ == "__main__":
    unittest.main()
