"""Per-board leaf storage for the hermes-kanban-manual host adapter.

Manages plugin-owned SQLite stores under:
    <kanban_home>/kanban/boards/<slug>/hermes-kanban-manual/
        ledger.db, activity.db, receiver.db, init.lock, scan-status.json

Invariants:
- Never writes kanban.db, board.json, or any Hermes core file, and never chmods core dirs.
- Refuses env overrides (HERMES_KANBAN_HOME/_DB/_BOARD) and non-canonical roots.
- Uses O_NOFOLLOW directory fds, 0700 leaf (fchmod only when st_uid == geteuid()),
  and O_CREAT|O_EXCL 0600 files so permissions hold under umask 0002.
- Enforces strict leaf lstat checks including active -journal files, refuses -wal/-shm,
  and validates TOCTOU (st_dev, st_ino) across sqlite3.connect.
- Opens SQLite in DELETE journal mode (query-only, never switches WAL files) with
  readbacks for DELETE mode, synchronous 2, busy_timeout 5000, foreign_keys 1.
- Bootstraps schemas under fcntl init.lock and fails closed on schema/version/identity
  mismatches without self-healing.
"""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import contextmanager
from dataclasses import dataclass
import errno
import fcntl
import json
import os
from pathlib import Path
import re
import secrets
import sqlite3
import stat
from typing import Iterator

from hermes_cli import kanban_db
from hermes_constants import get_default_hermes_root

from . import episode_ledger, handoff


LEAF_DIR_NAME = "hermes-kanban-manual"
LEDGER_DB_NAME = "ledger.db"
ACTIVITY_DB_NAME = "activity.db"
RECEIVER_DB_NAME = "receiver.db"
INIT_LOCK_NAME = "init.lock"
SCAN_STATUS_NAME = "scan-status.json"

SCHEMA_VERSION = 1
REQUIRED_ROLLBACK_MODE = "delete"
EXPECTED_SYNCHRONOUS = 2
EXPECTED_BUSY_TIMEOUT = 5000
EXPECTED_FOREIGN_KEYS = 1

BOARD_SLUG_RE = re.compile(r"\A[a-z0-9][a-z0-9_-]{0,63}\Z")
_SCAN_STATUS_TMP_RE = re.compile(r"\A\.scan-status\.[0-9a-f]{16}\.tmp\Z")
_RUNNER_TMP_RE = re.compile(r"\A\.runner\.[0-9a-f]{16}\.tmp\Z")
_FORBIDDEN_KANBAN_ENV_VARS = (
    "HERMES_KANBAN_HOME",
    "HERMES_KANBAN_DB",
    "HERMES_KANBAN_BOARD",
)
_LEDGER_REQUIRED_TABLES = frozenset(
    {"kmw_board_meta", "ledger_meta", "ledger_control", "shards", "episodes"}
)
_ACTIVITY_REQUIRED_TABLES = frozenset(
    {
        "kmw_activity_meta",
        "task_state",
        "task_principals",
        "comments",
        "handoff_events",
        "sender_retry_attempts",
        "sender_scan_state",
        "task_progress_evidence",
    }
)
_RECEIVER_REQUIRED_TABLES = frozenset({"kmw_receiver_meta", "seen_checks"})
_SEEN_CHECKS_REQUIRED_COLUMNS = frozenset(
    {"nonce", "loc", "assignee", "session_id", "first_seen", "expires_at"}
)

_BOARD_TICK_ERROR_CODES = frozenset(
    {
        "storage_env_override",
        "board_unavailable",
        "board_archived",
        "board_archived_or_replaced",
    }
)


class HostStorageError(Exception):
    """Fail-closed storage error carrying exact reason code and tool/tick mappings."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        store_kind: str = "storage",
    ) -> None:
        super().__init__(message)
        self.code = code
        self.store_kind = store_kind

    @property
    def tool_error_code(self) -> str:
        return "storage_unavailable"

    @property
    def tick_error_code(self) -> str:
        if self.code in _BOARD_TICK_ERROR_CODES or self.store_kind == "board":
            return "snapshot_unavailable"
        if self.code == "activity_schema_mismatch" or self.store_kind == "activity":
            return "activity_store_error"
        return "ledger_error"


@dataclass(frozen=True)
class SqlitePragmaReadback:
    sqlite_version: str
    journal_mode: str
    synchronous: int
    busy_timeout: int
    foreign_keys: int

    def to_dict(self) -> dict[str, object]:
        return {
            "sqlite_version": self.sqlite_version,
            "journal_mode": self.journal_mode,
            "synchronous": self.synchronous,
            "busy_timeout": self.busy_timeout,
            "foreign_keys": self.foreign_keys,
        }


@dataclass(frozen=True)
class BoardIdentity:
    slug: str
    board_dir: Path
    board_created_at: int
    board_dev: int
    board_ino: int


def o_cloexec() -> int:
    return getattr(os, "O_CLOEXEC", 0)


def o_nofollow() -> int:
    return getattr(os, "O_NOFOLLOW", 0)


def o_directory() -> int:
    return getattr(os, "O_DIRECTORY", 0)


def validate_board_slug(slug: object) -> str:
    if type(slug) is not str or slug == "default" or not BOARD_SLUG_RE.fullmatch(slug):
        raise HostStorageError(
            "board_unavailable",
            f"Board slug must be a valid named board (not 'default'): {slug!r}",
            store_kind="board",
        )
    return slug


def check_kanban_storage_root() -> Path:
    """Verify no HERMES_KANBAN_* env overrides exist and kanban_home equals default root."""
    for env_var in _FORBIDDEN_KANBAN_ENV_VARS:
        if os.environ.get(env_var):
            raise HostStorageError(
                "storage_env_override",
                f"Refusing host storage while {env_var} is set",
                store_kind="board",
            )
    try:
        khome = kanban_db.kanban_home().resolve()
        default_root = get_default_hermes_root().resolve()
    except (OSError, RuntimeError, ValueError) as exc:
        raise HostStorageError(
            "storage_env_override",
            f"Unable to resolve canonical kanban home: {exc}",
            store_kind="board",
        ) from exc
    if khome != default_root:
        raise HostStorageError(
            "storage_env_override",
            f"kanban_home() {khome} does not match default root {default_root}",
            store_kind="board",
        )
    return khome


def open_board_dir_fd(board_dir: Path) -> tuple[int, os.stat_result]:
    flags = os.O_RDONLY | o_directory() | o_nofollow() | o_cloexec()
    try:
        bfd = os.open(board_dir, flags)
    except FileNotFoundError as exc:
        raise HostStorageError(
            "board_unavailable",
            f"Board directory does not exist: {board_dir}",
            store_kind="board",
        ) from exc
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR, errno.EACCES, errno.EPERM):
            raise HostStorageError(
                "storage_permissions",
                f"Board directory failed safe open: {board_dir} ({exc})",
                store_kind="board",
            ) from exc
        raise HostStorageError(
            "board_unavailable",
            f"Unable to open board directory: {board_dir} ({exc})",
            store_kind="board",
        ) from exc

    try:
        st = os.fstat(bfd)
        euid = os.geteuid()
        if (
            not stat.S_ISDIR(st.st_mode)
            or st.st_uid != euid
            or (st.st_mode & 0o002) != 0
        ):
            raise HostStorageError(
                "storage_permissions",
                f"Board directory permissions/ownership invalid: mode={oct(st.st_mode)} uid={st.st_uid}",
                store_kind="board",
            )
        return bfd, st
    except BaseException:
        os.close(bfd)
        raise


def read_board_json_strict(bfd: int, slug: str) -> dict[str, object]:
    flags = os.O_RDONLY | o_nofollow() | o_cloexec()
    try:
        jfd = os.open("board.json", flags, dir_fd=bfd)
    except FileNotFoundError as exc:
        raise HostStorageError(
            "board_unavailable",
            f"Board metadata board.json missing for {slug!r}",
            store_kind="board",
        ) from exc
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.EACCES, errno.EPERM):
            raise HostStorageError(
                "storage_permissions",
                f"Board metadata board.json failed safe open for {slug!r}: {exc}",
                store_kind="board",
            ) from exc
        raise HostStorageError(
            "board_unavailable",
            f"Unable to open board.json for {slug!r}: {exc}",
            store_kind="board",
        ) from exc

    try:
        jst = os.fstat(jfd)
        if not stat.S_ISREG(jst.st_mode):
            raise HostStorageError(
                "storage_permissions",
                f"board.json is not a regular file for {slug!r}",
                store_kind="board",
            )
        chunks: list[bytes] = []
        while True:
            chunk = os.read(jfd, 65536)
            if not chunk:
                break
            chunks.append(chunk)
        raw_bytes = b"".join(chunks)
    except HostStorageError:
        raise
    except OSError as exc:
        raise HostStorageError(
            "board_unavailable",
            f"Unable to read board.json for {slug!r}: {exc}",
            store_kind="board",
        ) from exc
    finally:
        os.close(jfd)

    try:
        parsed = json.loads(raw_bytes.decode("utf-8-sig"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HostStorageError(
            "board_unavailable",
            f"Invalid JSON in board.json for {slug!r}: {exc}",
            store_kind="board",
        ) from exc

    if not isinstance(parsed, dict):
        raise HostStorageError(
            "board_unavailable",
            f"board.json must be a JSON object for {slug!r}",
            store_kind="board",
        )
    if "slug" in parsed and parsed["slug"] != slug:
        raise HostStorageError(
            "board_unavailable",
            f"board.json slug mismatch for {slug!r}: got {parsed['slug']!r}",
            store_kind="board",
        )
    archived = parsed.get("archived")
    if archived is True:
        raise HostStorageError(
            "board_archived",
            f"Board {slug!r} is archived",
            store_kind="board",
        )
    if archived is not False:
        raise HostStorageError(
            "board_unavailable",
            f"board.json archived field must be boolean false for {slug!r}",
            store_kind="board",
        )
    created_at = parsed.get("created_at")
    if type(created_at) is not int or created_at <= 0:
        raise HostStorageError(
            "board_unavailable",
            f"board.json created_at must be a positive integer for {slug!r}",
            store_kind="board",
        )
    return parsed


def _verify_board_and_open_bfd(slug: str) -> tuple[int, BoardIdentity]:
    slug = validate_board_slug(slug)
    check_kanban_storage_root()
    bdir = kanban_db.board_dir(slug)
    bfd, bst = open_board_dir_fd(bdir)
    try:
        if not kanban_db.board_exists(slug):
            raise HostStorageError(
                "board_unavailable",
                f"Board does not exist: {slug!r}",
                store_kind="board",
            )
        meta = read_board_json_strict(bfd, slug)
        expected_db = bdir / "kanban.db"
        resolved_db = kanban_db.kanban_db_path(slug)
        try:
            if resolved_db.parent.resolve() != bdir.resolve() or resolved_db.name != "kanban.db":
                raise HostStorageError(
                    "board_unavailable",
                    f"kanban_db_path({slug!r}) does not match {expected_db}",
                    store_kind="board",
                )
        except OSError as exc:
            raise HostStorageError(
                "board_unavailable",
                f"Unable to verify kanban.db path for {slug!r}: {exc}",
                store_kind="board",
            ) from exc

        try:
            kst = os.lstat("kanban.db", dir_fd=bfd)
        except FileNotFoundError as exc:
            raise HostStorageError(
                "board_unavailable",
                f"kanban.db missing for board {slug!r}",
                store_kind="board",
            ) from exc
        except OSError as exc:
            raise HostStorageError(
                "board_unavailable",
                f"Unable to lstat kanban.db for board {slug!r}: {exc}",
                store_kind="board",
            ) from exc
        if not stat.S_ISREG(kst.st_mode):
            raise HostStorageError(
                "board_unavailable",
                f"kanban.db is not a regular file for board {slug!r}",
                store_kind="board",
            )

        ident = BoardIdentity(
            slug=slug,
            board_dir=bdir,
            board_created_at=int(meta["created_at"]),  # type: ignore[arg-type]
            board_dev=bst.st_dev,
            board_ino=bst.st_ino,
        )
        return bfd, ident
    except BaseException:
        os.close(bfd)
        raise


def open_or_create_leaf_fd(bfd: int, *, create: bool) -> tuple[int, os.stat_result]:
    if create:
        try:
            os.mkdir(LEAF_DIR_NAME, 0o700, dir_fd=bfd)
        except FileExistsError:
            pass
        except OSError as exc:
            raise HostStorageError(
                "storage_permissions",
                f"Failed to create leaf directory: {exc}",
                store_kind="storage",
            ) from exc

    flags = os.O_RDONLY | o_directory() | o_nofollow() | o_cloexec()
    try:
        lfd = os.open(LEAF_DIR_NAME, flags, dir_fd=bfd)
    except OSError as exc:
        raise HostStorageError(
            "storage_permissions",
            f"Leaf directory failed safe open: {exc}",
            store_kind="storage",
        ) from exc

    try:
        lst = os.fstat(lfd)
        euid = os.geteuid()
        if not stat.S_ISDIR(lst.st_mode) or lst.st_uid != euid:
            raise HostStorageError(
                "storage_permissions",
                f"Leaf directory invalid or unowned: mode={oct(lst.st_mode)} uid={lst.st_uid}",
                store_kind="storage",
            )
        if create:
            os.fchmod(lfd, 0o700)
            lst = os.fstat(lfd)
        if (lst.st_mode & 0o077) != 0:
            raise HostStorageError(
                "storage_permissions",
                f"Leaf directory permissions too permissive: mode={oct(lst.st_mode)}",
                store_kind="storage",
            )
        return lfd, lst
    except BaseException:
        os.close(lfd)
        raise


def ensure_leaf_file_0600(lfd: int, filename: str) -> None:
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | o_nofollow() | o_cloexec()
    try:
        fd = os.open(filename, flags, 0o600, dir_fd=lfd)
    except FileExistsError:
        return
    except OSError as exc:
        raise HostStorageError(
            "storage_permissions",
            f"Unable to create leaf file {filename!r}: {exc}",
            store_kind="storage",
        ) from exc
    os.close(fd)


def _validate_leaf_entries(
    leaf_dir: Path, lfd: int, expected_leaf_id: tuple[int, int]
) -> dict[str, tuple[int, int]]:
    """Validate every entry in leaf with strict lstat checks; refuse -wal/-shm with storage_journal_mode."""
    euid = os.geteuid()
    try:
        leaf_lst = os.lstat(leaf_dir)
    except OSError as exc:
        raise HostStorageError(
            "storage_permissions",
            f"Unable to lstat leaf directory {leaf_dir}: {exc}",
            store_kind="storage",
        ) from exc
    if not stat.S_ISDIR(leaf_lst.st_mode) or (leaf_lst.st_dev, leaf_lst.st_ino) != expected_leaf_id:
        raise HostStorageError(
            "storage_permissions",
            f"Leaf directory identity changed before listing: {leaf_dir}",
            store_kind="storage",
        )
    try:
        names = os.listdir(leaf_dir)
    except OSError as exc:
        raise HostStorageError(
            "storage_permissions",
            f"Unable to list leaf directory: {exc}",
            store_kind="storage",
        ) from exc

    # Refuse WAL sidecars first so -wal/-shm always surfaces storage_journal_mode.
    for name in names:
        if name.endswith("-wal") or name.endswith("-shm"):
            raise HostStorageError(
                "storage_journal_mode",
                f"WAL sidecar file present in leaf: {name!r}",
                store_kind="storage",
            )

    identities: dict[str, tuple[int, int]] = {}
    for name in names:
        try:
            st = os.lstat(name, dir_fd=lfd)
        except FileNotFoundError:
            if (
                name.endswith("-journal")
                or _SCAN_STATUS_TMP_RE.fullmatch(name)
                or _RUNNER_TMP_RE.fullmatch(name)
            ):
                continue
            raise HostStorageError(
                "storage_permissions",
                f"Leaf entry disappeared unexpectedly: {name!r}",
                store_kind="storage",
            )
        except OSError as exc:
            raise HostStorageError(
                "storage_permissions",
                f"Unable to lstat leaf entry {name!r}: {exc}",
                store_kind="storage",
            ) from exc

        if (
            not stat.S_ISREG(st.st_mode)
            or st.st_uid != euid
            or (st.st_mode & 0o077) != 0
            or st.st_nlink != 1
        ):
            raise HostStorageError(
                "storage_permissions",
                (
                    f"Leaf file {name!r} failed permission/link/ownership check: "
                    f"mode={oct(st.st_mode)} uid={st.st_uid} nlink={st.st_nlink}"
                ),
                store_kind="storage",
            )
        identities[name] = (st.st_dev, st.st_ino)

    return identities


@contextmanager
def _hold_init_lock(lfd: int, expected_identity: tuple[int, int]) -> Iterator[None]:
    flags = os.O_RDWR | o_nofollow() | o_cloexec()
    try:
        lock_fd = os.open(INIT_LOCK_NAME, flags, dir_fd=lfd)
    except OSError as exc:
        raise HostStorageError(
            "storage_permissions",
            f"Unable to open {INIT_LOCK_NAME}: {exc}",
            store_kind="storage",
        ) from exc

    locked = False
    try:
        st = os.fstat(lock_fd)
        euid = os.geteuid()
        if (
            not stat.S_ISREG(st.st_mode)
            or st.st_uid != euid
            or (st.st_mode & 0o077) != 0
            or st.st_nlink != 1
            or (st.st_dev, st.st_ino) != expected_identity
        ):
            raise HostStorageError(
                "storage_permissions",
                f"{INIT_LOCK_NAME} failed identity/permission check",
                store_kind="storage",
            )
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        locked = True
        yield
    except HostStorageError:
        raise
    except OSError as exc:
        raise HostStorageError(
            "storage_unavailable",
            f"Unable to acquire {INIT_LOCK_NAME}: {exc}",
            store_kind="storage",
        ) from exc
    finally:
        if locked:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
            except OSError:
                pass
        os.close(lock_fd)


def _verify_toctou_identity(
    db_path: Path, expected_identity: tuple[int, int], *, store_kind: str
) -> None:
    try:
        lst = os.lstat(db_path)
        st = os.stat(db_path)
    except OSError as exc:
        raise HostStorageError(
            "storage_permissions",
            f"Unable to verify DB identity after connect for {db_path.name}: {exc}",
            store_kind=store_kind,
        ) from exc
    if (
        not stat.S_ISREG(lst.st_mode)
        or (lst.st_dev, lst.st_ino) != expected_identity
        or (st.st_dev, st.st_ino) != expected_identity
    ):
        raise HostStorageError(
            "storage_permissions",
            f"TOCTOU file identity mismatch across connect for {db_path.name}",
            store_kind=store_kind,
        )


def _verify_sqlite_pragmas(
    conn: sqlite3.Connection, *, store_kind: str
) -> SqlitePragmaReadback:
    """Verify SQLite PRAGMAs in strict order without ever assigning journal_mode."""
    try:
        jrow = conn.execute("PRAGMA journal_mode").fetchone()
    except sqlite3.Error as exc:
        raise HostStorageError(
            "storage_unavailable",
            f"Unable to query PRAGMA journal_mode: {exc}",
            store_kind=store_kind,
        ) from exc
    jmode = str(jrow[0]).strip().lower() if jrow and jrow[0] is not None else ""
    if jmode != REQUIRED_ROLLBACK_MODE:
        raise HostStorageError(
            "storage_journal_mode",
            f"Refusing non-DELETE SQLite journal mode: {jmode!r}",
            store_kind=store_kind,
        )

    try:
        conn.execute("PRAGMA synchronous = FULL")
        srow = conn.execute("PRAGMA synchronous").fetchone()
        synchronous = int(srow[0]) if srow and srow[0] is not None else -1
    except (sqlite3.Error, TypeError, ValueError) as exc:
        raise HostStorageError(
            "storage_pragma_mismatch",
            f"Failed setting/reading PRAGMA synchronous: {exc}",
            store_kind=store_kind,
        ) from exc
    if synchronous != EXPECTED_SYNCHRONOUS:
        raise HostStorageError(
            "storage_pragma_mismatch",
            f"Expected PRAGMA synchronous={EXPECTED_SYNCHRONOUS}, got {synchronous!r}",
            store_kind=store_kind,
        )

    try:
        brow = conn.execute("PRAGMA busy_timeout").fetchone()
        busy_timeout = int(brow[0]) if brow and brow[0] is not None else -1
    except (sqlite3.Error, TypeError, ValueError) as exc:
        raise HostStorageError(
            "storage_pragma_mismatch",
            f"Failed reading PRAGMA busy_timeout: {exc}",
            store_kind=store_kind,
        ) from exc
    if busy_timeout != EXPECTED_BUSY_TIMEOUT:
        raise HostStorageError(
            "storage_pragma_mismatch",
            f"Expected PRAGMA busy_timeout={EXPECTED_BUSY_TIMEOUT}, got {busy_timeout!r}",
            store_kind=store_kind,
        )

    try:
        conn.execute("PRAGMA foreign_keys = ON")
        frow = conn.execute("PRAGMA foreign_keys").fetchone()
        foreign_keys = int(frow[0]) if frow and frow[0] is not None else -1
    except (sqlite3.Error, TypeError, ValueError) as exc:
        raise HostStorageError(
            "storage_pragma_mismatch",
            f"Failed setting/reading PRAGMA foreign_keys: {exc}",
            store_kind=store_kind,
        ) from exc
    if foreign_keys != EXPECTED_FOREIGN_KEYS:
        raise HostStorageError(
            "storage_pragma_mismatch",
            f"Expected PRAGMA foreign_keys={EXPECTED_FOREIGN_KEYS}, got {foreign_keys!r}",
            store_kind=store_kind,
        )

    return SqlitePragmaReadback(
        sqlite3.sqlite_version,
        jmode,
        synchronous,
        busy_timeout,
        foreign_keys,
    )


def _open_verified_sqlite(
    db_path: Path,
    expected_identity: tuple[int, int],
    *,
    store_kind: str,
) -> tuple[sqlite3.Connection, SqlitePragmaReadback]:
    try:
        conn = sqlite3.connect(str(db_path), timeout=5, check_same_thread=False)
    except sqlite3.Error as exc:
        raise HostStorageError(
            "storage_unavailable",
            f"Unable to open SQLite database {db_path.name}: {exc}",
            store_kind=store_kind,
        ) from exc

    try:
        _verify_toctou_identity(db_path, expected_identity, store_kind=store_kind)
        readback = _verify_sqlite_pragmas(conn, store_kind=store_kind)
        return conn, readback
    except BaseException:
        try:
            conn.close()
        except sqlite3.Error:
            pass
        raise


def _user_tables(conn: sqlite3.Connection) -> set[str]:
    rows = conn.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
    ).fetchall()
    return {str(r[0]) for r in rows}


@contextmanager
def _atomic_bootstrap_tx(conn: sqlite3.Connection) -> Iterator[sqlite3.Cursor]:
    """Run pristine metadata + DDL bootstrap inside a single atomic SQLite transaction."""
    old_iso = conn.isolation_level
    conn.isolation_level = None
    started = False
    try:
        conn.execute("BEGIN IMMEDIATE")
        started = True
        cur = conn.cursor()
        try:
            yield cur
            conn.execute("COMMIT")
            started = False
        finally:
            cur.close()
    except BaseException:
        if started:
            try:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
        raise
    finally:
        conn.isolation_level = old_iso


def _bootstrap_or_verify_ledger(
    conn: sqlite3.Connection, ident: BoardIdentity
) -> episode_ledger.EpisodeLedger:
    try:
        tables = _user_tables(conn)
    except sqlite3.Error as exc:
        raise HostStorageError(
            "ledger_schema_mismatch",
            f"Unable to inspect ledger schema: {exc}",
            store_kind="ledger",
        ) from exc

    if not tables:
        try:
            with _atomic_bootstrap_tx(conn) as cur:
                cur.execute(
                    """
                    CREATE TABLE kmw_board_meta (
                        singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
                        schema_version INTEGER NOT NULL,
                        slug TEXT NOT NULL,
                        board_created_at INTEGER NOT NULL
                    )
                    """
                )
                cur.execute(
                    "INSERT INTO kmw_board_meta (singleton_id, schema_version, slug, board_created_at) "
                    "VALUES (1, ?, ?, ?)",
                    (SCHEMA_VERSION, ident.slug, ident.board_created_at),
                )
                episode_ledger._bootstrap_schema_in_cursor(cur)
        except episode_ledger.LedgerInconsistentError as exc:
            raise HostStorageError(
                "ledger_schema_mismatch",
                f"Ledger schema inconsistent: {exc}",
                store_kind="ledger",
            ) from exc
        except (sqlite3.Error, episode_ledger.LedgerError) as exc:
            raise HostStorageError(
                "storage_unavailable",
                f"Failed bootstrapping kmw_board_meta: {exc}",
                store_kind="ledger",
            ) from exc
    else:
        if not _LEDGER_REQUIRED_TABLES.issubset(tables):
            missing = sorted(_LEDGER_REQUIRED_TABLES - tables)
            raise HostStorageError(
                "ledger_schema_mismatch",
                f"Ledger DB missing required tables: {missing}",
                store_kind="ledger",
            )
        try:
            rows = conn.execute(
                "SELECT singleton_id, schema_version, slug, board_created_at FROM kmw_board_meta"
            ).fetchall()
        except sqlite3.Error as exc:
            raise HostStorageError(
                "ledger_schema_mismatch",
                f"Invalid kmw_board_meta table: {exc}",
                store_kind="ledger",
            ) from exc
        if len(rows) != 1 or rows[0][0] != 1 or rows[0][1] != SCHEMA_VERSION:
            raise HostStorageError(
                "ledger_schema_mismatch",
                f"Invalid kmw_board_meta version/singleton row: {rows!r}",
                store_kind="ledger",
            )
        meta_slug, meta_created_at = rows[0][2], rows[0][3]
        if meta_slug != ident.slug or meta_created_at != ident.board_created_at:
            raise HostStorageError(
                "board_identity_mismatch",
                (
                    f"Ledger board identity mismatch: expected ({ident.slug!r}, {ident.board_created_at}), "
                    f"got ({meta_slug!r}, {meta_created_at!r})"
                ),
                store_kind="ledger",
            )

    try:
        return episode_ledger.EpisodeLedger(conn, initialize=True)
    except episode_ledger.LedgerInconsistentError as exc:
        raise HostStorageError(
            "ledger_schema_mismatch",
            f"Ledger schema inconsistent: {exc}",
            store_kind="ledger",
        ) from exc
    except episode_ledger.LedgerError as exc:
        raise HostStorageError(
            "storage_unavailable",
            f"Ledger initialization failed: {exc}",
            store_kind="ledger",
        ) from exc


def _bootstrap_or_verify_activity(
    activity_path: Path, expected_identity: tuple[int, int]
) -> tuple[handoff.SQLiteHandoffStore, SqlitePragmaReadback]:
    check_conn, _ = _open_verified_sqlite(
        activity_path, expected_identity, store_kind="activity"
    )
    try:
        try:
            tables = _user_tables(check_conn)
        except sqlite3.Error as exc:
            raise HostStorageError(
                "activity_schema_mismatch",
                f"Unable to inspect activity schema: {exc}",
                store_kind="activity",
            ) from exc

        if not tables:
            try:
                with _atomic_bootstrap_tx(check_conn) as cur:
                    cur.execute(
                        """
                        CREATE TABLE kmw_activity_meta (
                            singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
                            schema_version INTEGER NOT NULL
                        )
                        """
                    )
                    cur.execute(
                        "INSERT INTO kmw_activity_meta (singleton_id, schema_version) VALUES (1, ?)",
                        (SCHEMA_VERSION,),
                    )
                    handoff._create_schema_in_cursor(cur)
            except sqlite3.Error as exc:
                raise HostStorageError(
                    "storage_unavailable",
                    f"Failed bootstrapping kmw_activity_meta: {exc}",
                    store_kind="activity",
                ) from exc
        else:
            if not _ACTIVITY_REQUIRED_TABLES.issubset(tables):
                missing = sorted(_ACTIVITY_REQUIRED_TABLES - tables)
                raise HostStorageError(
                    "activity_schema_mismatch",
                    f"Activity DB missing required tables: {missing}",
                    store_kind="activity",
                )
            try:
                rows = check_conn.execute(
                    "SELECT singleton_id, schema_version FROM kmw_activity_meta"
                ).fetchall()
            except sqlite3.Error as exc:
                raise HostStorageError(
                    "activity_schema_mismatch",
                    f"Invalid kmw_activity_meta table: {exc}",
                    store_kind="activity",
                ) from exc
            if len(rows) != 1 or rows[0][0] != 1 or rows[0][1] != SCHEMA_VERSION:
                raise HostStorageError(
                    "activity_schema_mismatch",
                    f"Invalid kmw_activity_meta version/singleton row: {rows!r}",
                    store_kind="activity",
                )
    finally:
        check_conn.close()

    try:
        store = handoff.SQLiteHandoffStore(activity_path)
    except sqlite3.Error as exc:
        raise HostStorageError(
            "storage_unavailable",
            f"Unable to open SQLiteHandoffStore: {exc}",
            store_kind="activity",
        ) from exc

    try:
        _verify_toctou_identity(activity_path, expected_identity, store_kind="activity")
        readback = _verify_sqlite_pragmas(store._conn, store_kind="activity")
        after_tables = _user_tables(store._conn)
        if not _ACTIVITY_REQUIRED_TABLES.issubset(after_tables):
            missing = sorted(_ACTIVITY_REQUIRED_TABLES - after_tables)
            raise HostStorageError(
                "activity_schema_mismatch",
                f"Activity DB incomplete after open: {missing}",
                store_kind="activity",
            )
        return store, readback
    except BaseException:
        try:
            store.close()
        except sqlite3.Error:
            pass
        raise


def _bootstrap_or_verify_receiver(conn: sqlite3.Connection) -> None:
    try:
        tables = _user_tables(conn)
    except sqlite3.Error as exc:
        raise HostStorageError(
            "receiver_schema_mismatch",
            f"Unable to inspect receiver schema: {exc}",
            store_kind="receiver",
        ) from exc

    if not tables:
        try:
            with _atomic_bootstrap_tx(conn) as cur:
                cur.execute(
                    """
                    CREATE TABLE kmw_receiver_meta (
                        singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
                        schema_version INTEGER NOT NULL
                    )
                    """
                )
                cur.execute(
                    "INSERT INTO kmw_receiver_meta (singleton_id, schema_version) VALUES (1, ?)",
                    (SCHEMA_VERSION,),
                )
                cur.execute(
                    """
                    CREATE TABLE seen_checks (
                        nonce TEXT PRIMARY KEY,
                        loc TEXT NOT NULL,
                        assignee TEXT NOT NULL,
                        session_id TEXT NOT NULL,
                        first_seen INTEGER NOT NULL,
                        expires_at INTEGER NOT NULL
                    )
                    """
                )
        except sqlite3.Error as exc:
            raise HostStorageError(
                "storage_unavailable",
                f"Failed bootstrapping receiver schema: {exc}",
                store_kind="receiver",
            ) from exc
    else:
        if not _RECEIVER_REQUIRED_TABLES.issubset(tables):
            missing = sorted(_RECEIVER_REQUIRED_TABLES - tables)
            raise HostStorageError(
                "receiver_schema_mismatch",
                f"Receiver DB missing required tables: {missing}",
                store_kind="receiver",
            )
        try:
            rows = conn.execute(
                "SELECT singleton_id, schema_version FROM kmw_receiver_meta"
            ).fetchall()
            col_rows = conn.execute("PRAGMA table_info(seen_checks)").fetchall()
        except sqlite3.Error as exc:
            raise HostStorageError(
                "receiver_schema_mismatch",
                f"Invalid receiver schema tables: {exc}",
                store_kind="receiver",
            ) from exc
        if len(rows) != 1 or rows[0][0] != 1 or rows[0][1] != SCHEMA_VERSION:
            raise HostStorageError(
                "receiver_schema_mismatch",
                f"Invalid kmw_receiver_meta version/singleton row: {rows!r}",
                store_kind="receiver",
            )
        cols = {str(r[1]) for r in col_rows}
        if not _SEEN_CHECKS_REQUIRED_COLUMNS.issubset(cols):
            missing_cols = sorted(_SEEN_CHECKS_REQUIRED_COLUMNS - cols)
            raise HostStorageError(
                "receiver_schema_mismatch",
                f"seen_checks missing required columns: {missing_cols}",
                store_kind="receiver",
            )


class BoardStore:
    """Per-board opened leaf store bundle with tick identity verification and clean teardown."""

    def __init__(
        self,
        *,
        identity: BoardIdentity,
        leaf_dir: Path,
        leaf_dev: int,
        leaf_ino: int,
        db_identities: dict[str, tuple[int, int]],
        ledger_conn: sqlite3.Connection | None,
        ledger: episode_ledger.EpisodeLedger | None,
        activity_store: handoff.SQLiteHandoffStore | None,
        receiver_conn: sqlite3.Connection | None,
        pragmas: dict[str, SqlitePragmaReadback],
    ) -> None:
        self.slug = identity.slug
        self.board_dir = identity.board_dir
        self.leaf_dir = leaf_dir
        self.board_created_at = identity.board_created_at
        self.board_dev = identity.board_dev
        self.board_ino = identity.board_ino
        self.leaf_dev = leaf_dev
        self.leaf_ino = leaf_ino
        self._db_identities = dict(db_identities)
        self.ledger_conn = ledger_conn
        self.ledger = ledger
        self.activity_store = activity_store
        self.receiver_conn = receiver_conn
        self.pragmas = dict(pragmas)
        self.sqlite_version = sqlite3.sqlite_version
        self._closed = False

    def close(self) -> None:
        """Close all open SQLite handles for this board idempotently."""
        self._closed = True
        if self.activity_store is not None:
            try:
                self.activity_store.close()
            except sqlite3.Error:
                pass
            self.activity_store = None
        if self.ledger_conn is not None:
            try:
                self.ledger_conn.close()
            except sqlite3.Error:
                pass
            self.ledger_conn = None
            self.ledger = None
        if self.receiver_conn is not None:
            try:
                self.receiver_conn.close()
            except sqlite3.Error:
                pass
            self.receiver_conn = None

    def __enter__(self) -> BoardStore:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def check_board_identity(self) -> None:
        """Re-lstat board_dir, leaf, and leaf files on every tick.

        On board archive, replacement, or disappearance: closes all board connections
        and raises HostStorageError('board_archived_or_replaced').
        """
        check_kanban_storage_root()
        try:
            bst_lstat = os.lstat(self.board_dir)
        except FileNotFoundError as exc:
            self.close()
            raise HostStorageError(
                "board_archived_or_replaced",
                f"Board directory disappeared: {self.board_dir}",
                store_kind="board",
            ) from exc
        except OSError as exc:
            self.close()
            raise HostStorageError(
                "board_archived_or_replaced",
                f"Unable to lstat board directory {self.board_dir}: {exc}",
                store_kind="board",
            ) from exc

        if not stat.S_ISDIR(bst_lstat.st_mode):
            self.close()
            raise HostStorageError(
                "storage_permissions",
                f"Board directory is no longer a directory: {self.board_dir}",
                store_kind="board",
            )
        if (bst_lstat.st_dev, bst_lstat.st_ino) != (self.board_dev, self.board_ino):
            self.close()
            raise HostStorageError(
                "board_archived_or_replaced",
                f"Board directory (st_dev, st_ino) changed for {self.slug!r}",
                store_kind="board",
            )

        try:
            bfd, bst = open_board_dir_fd(self.board_dir)
        except HostStorageError as exc:
            self.close()
            if exc.code == "board_unavailable":
                raise HostStorageError(
                    "board_archived_or_replaced",
                    str(exc),
                    store_kind="board",
                ) from exc
            raise

        try:
            if (bst.st_dev, bst.st_ino) != (self.board_dev, self.board_ino):
                self.close()
                raise HostStorageError(
                    "board_archived_or_replaced",
                    f"Board directory (st_dev, st_ino) changed during open for {self.slug!r}",
                    store_kind="board",
                )
            try:
                meta = read_board_json_strict(bfd, self.slug)
            except HostStorageError as exc:
                self.close()
                if exc.code in ("board_archived", "board_unavailable"):
                    raise HostStorageError(
                        "board_archived_or_replaced",
                        str(exc),
                        store_kind="board",
                    ) from exc
                raise

            if int(meta["created_at"]) != self.board_created_at:  # type: ignore[arg-type]
                self.close()
                raise HostStorageError(
                    "board_archived_or_replaced",
                    f"Board created_at changed for {self.slug!r}",
                    store_kind="board",
                )

            lfd, lst = open_or_create_leaf_fd(bfd, create=False)
            try:
                if (lst.st_dev, lst.st_ino) != (self.leaf_dev, self.leaf_ino):
                    self.close()
                    raise HostStorageError(
                        "board_archived_or_replaced",
                        f"Leaf directory identity changed for {self.slug!r}",
                        store_kind="board",
                    )
                identities = _validate_leaf_entries(
                    self.leaf_dir, lfd, (self.leaf_dev, self.leaf_ino)
                )
                for filename, expected_id in self._db_identities.items():
                    if identities.get(filename) != expected_id:
                        self.close()
                        raise HostStorageError(
                            "storage_permissions",
                            f"Open leaf database {filename!r} was replaced on disk",
                            store_kind="storage",
                        )
            finally:
                os.close(lfd)
        finally:
            os.close(bfd)

    def diagnostics(self) -> dict[str, object]:
        """Return read-only SQLite diagnostics including sqlite_version and PRAGMA readbacks."""
        return {
            "board": self.slug,
            "sqlite_version": self.sqlite_version,
            "pragmas": {name: rb.to_dict() for name, rb in self.pragmas.items()},
        }

    def write_scan_status(self, extra: Mapping[str, object] | None = None) -> Path:
        """Atomically write scan-status.json (mode 0600, umask-independent) inside the leaf."""
        payload: dict[str, object] = self.diagnostics()
        if extra is not None:
            for k, v in extra.items():
                payload[str(k)] = v
        raw = (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")

        self.check_board_identity()
        bfd, _ = open_board_dir_fd(self.board_dir)
        try:
            lfd, _ = open_or_create_leaf_fd(bfd, create=False)
            try:
                tmp_name = f".scan-status.{secrets.token_hex(8)}.tmp"
                flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | o_nofollow() | o_cloexec()
                fd = os.open(tmp_name, flags, 0o600, dir_fd=lfd)
                try:
                    view = memoryview(raw)
                    written = 0
                    while written < len(raw):
                        written += os.write(fd, view[written:])
                    os.fsync(fd)
                except BaseException:
                    os.close(fd)
                    try:
                        os.unlink(tmp_name, dir_fd=lfd)
                    except OSError:
                        pass
                    raise
                os.close(fd)
                try:
                    os.replace(tmp_name, SCAN_STATUS_NAME, src_dir_fd=lfd, dst_dir_fd=lfd)
                except BaseException:
                    try:
                        os.unlink(tmp_name, dir_fd=lfd)
                    except OSError:
                        pass
                    raise
            finally:
                os.close(lfd)
        finally:
            os.close(bfd)
        return self.leaf_dir / SCAN_STATUS_NAME


def open_board_store(
    slug: str,
    *,
    open_ledger: bool = True,
    open_activity: bool = True,
    open_receiver: bool = True,
) -> BoardStore:
    """Validate board, bootstrap/verify per-board leaf, and open requested SQLite stores."""
    bfd, ident = _verify_board_and_open_bfd(slug)
    try:
        lfd, lst = open_or_create_leaf_fd(bfd, create=True)
        try:
            leaf_dir = ident.board_dir / LEAF_DIR_NAME
            required_files = [INIT_LOCK_NAME]
            if open_ledger:
                required_files.append(LEDGER_DB_NAME)
            if open_activity:
                required_files.append(ACTIVITY_DB_NAME)
            if open_receiver:
                required_files.append(RECEIVER_DB_NAME)

            for fname in required_files:
                ensure_leaf_file_0600(lfd, fname)

            identities = _validate_leaf_entries(leaf_dir, lfd, (lst.st_dev, lst.st_ino))
            for fname in required_files:
                if fname not in identities:
                    raise HostStorageError(
                        "storage_permissions",
                        f"Required leaf file missing after validation: {fname!r}",
                        store_kind="storage",
                    )

            ledger_conn: sqlite3.Connection | None = None
            ledger: episode_ledger.EpisodeLedger | None = None
            activity_store: handoff.SQLiteHandoffStore | None = None
            receiver_conn: sqlite3.Connection | None = None
            pragmas: dict[str, SqlitePragmaReadback] = {}
            db_identities: dict[str, tuple[int, int]] = {}

            try:
                with _hold_init_lock(lfd, identities[INIT_LOCK_NAME]):
                    if open_ledger:
                        ledger_id = identities[LEDGER_DB_NAME]
                        ledger_conn, ledger_rb = _open_verified_sqlite(
                            leaf_dir / LEDGER_DB_NAME,
                            ledger_id,
                            store_kind="ledger",
                        )
                        ledger = _bootstrap_or_verify_ledger(ledger_conn, ident)
                        pragmas["ledger"] = ledger_rb
                        db_identities[LEDGER_DB_NAME] = ledger_id

                    if open_activity:
                        activity_id = identities[ACTIVITY_DB_NAME]
                        activity_store, activity_rb = _bootstrap_or_verify_activity(
                            leaf_dir / ACTIVITY_DB_NAME,
                            activity_id,
                        )
                        pragmas["activity"] = activity_rb
                        db_identities[ACTIVITY_DB_NAME] = activity_id

                    if open_receiver:
                        receiver_id = identities[RECEIVER_DB_NAME]
                        receiver_conn, receiver_rb = _open_verified_sqlite(
                            leaf_dir / RECEIVER_DB_NAME,
                            receiver_id,
                            store_kind="receiver",
                        )
                        _bootstrap_or_verify_receiver(receiver_conn)
                        pragmas["receiver"] = receiver_rb
                        db_identities[RECEIVER_DB_NAME] = receiver_id

                return BoardStore(
                    identity=ident,
                    leaf_dir=leaf_dir,
                    leaf_dev=lst.st_dev,
                    leaf_ino=lst.st_ino,
                    db_identities=db_identities,
                    ledger_conn=ledger_conn,
                    ledger=ledger,
                    activity_store=activity_store,
                    receiver_conn=receiver_conn,
                    pragmas=pragmas,
                )
            except BaseException:
                if activity_store is not None:
                    try:
                        activity_store.close()
                    except sqlite3.Error:
                        pass
                if ledger_conn is not None:
                    try:
                        ledger_conn.close()
                    except sqlite3.Error:
                        pass
                if receiver_conn is not None:
                    try:
                        receiver_conn.close()
                    except sqlite3.Error:
                        pass
                raise
        finally:
            os.close(lfd)
    finally:
        os.close(bfd)
