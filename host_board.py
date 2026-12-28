"""Read-only board snapshots, revalidation, dispatcher guard, runner lock, and assignee gate.

Implements host-adapter board operations:
- Board enumeration: list_boards(include_archived=False) intersected with policy-approved
  named boards, always excluding 'default'.
- Read-only board snapshot and same-code single-card revalidator:
  read_only_db_uri, PRAGMA query_only=1 with readback, sqlite3.Row, lossy UTF-8
  text_factory, single BEGIN DEFERRED...ROLLBACK transaction with before/after inode
  verification -> board_replaced.
- Two-part dispatcher guard:
  (a) process env pins unset,
  (b) merged load_config_readonly()["kanban"] has dispatch_in_gateway is False and
      reconcile_orphans is False (with merged-config truthiness helper ignoring env overrides).
  Never opens, creates, locks, or probes any native dispatch lock file.
- Per-board runner lock and atomic runner record:
  fcntl.flock(LOCK_EX|LOCK_NB) on <leaf>/runner.lock (0600 O_EXCL; contended ->
  runner_contended) and atomic <leaf>/runner.json {"v":1,"profile","instance","since"}
  (0600 inside the leaf, staged as .runner.<16hex>.tmp so concurrent host_store leaf
  validation tolerates vanishing staging temps while keeping full lstat checks).
- Native assignee gate reuse:
  hermes_cli.kanban_db_dispatch._profile_exists_fn() with compat detector
  (assignee_gate_incompatible) and fail-closed None/exception handling
  (assignee_gate_unavailable).
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
import errno
import fcntl
import inspect
import json
import os
from pathlib import Path
import secrets
import sqlite3
import stat
import time
from typing import Any
import uuid

from hermes_cli import kanban_db
from hermes_cli import kanban_db_boards
from hermes_cli import kanban_db_dispatch
from hermes_cli.config import load_config_readonly
from sqlite_support import read_only_db_uri

from . import card_predicate, host_store


RUNNER_LOCK_NAME = "runner.lock"
RUNNER_RECORD_NAME = "runner.json"
RUNNER_RECORD_VERSION = 1

_GUARD_ENV_PINS = (
    "HERMES_KANBAN_TASK",
    "HERMES_KANBAN_DB",
    "HERMES_KANBAN_HOME",
    "HERMES_KANBAN_BOARD",
)
_UNSET = object()


class HostBoardError(Exception):
    """Fail-closed board-adapter error carrying exact reason code."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        detail: str | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.detail = detail


@dataclass(frozen=True)
class _BoardReadTarget:
    slug: str
    board_dir: Path
    db_path: Path
    board_created_at: int
    board_dir_id: tuple[int, int]
    db_file_id: tuple[int, int]


@dataclass(frozen=True)
class AssigneeGateDecision:
    allowed: bool
    reason: str
    detail: str | None = None


class BoardRunnerLease:
    """Held per-board exclusive flock on <leaf>/runner.lock with idempotent release."""

    def __init__(
        self,
        *,
        slug: str,
        profile: str,
        instance: str,
        since: int,
        leaf_dir: Path,
        lock_fd: int,
        record: dict[str, Any],
    ) -> None:
        self.slug = slug
        self.profile = profile
        self.instance = instance
        self.since = since
        self.leaf_dir = leaf_dir
        self.lock_path = leaf_dir / RUNNER_LOCK_NAME
        self.record_path = leaf_dir / RUNNER_RECORD_NAME
        self._lock_fd: int | None = lock_fd
        self._record = dict(record)

    @property
    def held(self) -> bool:
        return self._lock_fd is not None

    @property
    def record(self) -> dict[str, Any]:
        return dict(self._record)

    def release(self) -> None:
        """Unlock and close runner.lock idempotently."""
        fd = self._lock_fd
        if fd is None:
            return
        self._lock_fd = None
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

    def close(self) -> None:
        self.release()

    def __enter__(self) -> BoardRunnerLease:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()


@dataclass(frozen=True)
class RunnerLockResult:
    acquired: bool
    reason: str
    lease: BoardRunnerLease | None = None
    record: dict[str, Any] | None = None


def _lossy_utf8_text(raw: bytes) -> str:
    return raw.decode("utf-8", "replace")


def _lossy_value(value: Any) -> Any:
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8", "replace")
    return value


def _row_get(row: sqlite3.Row, col: str, default: Any = None) -> Any:
    if col not in row.keys():
        return default
    return _lossy_value(row[col])


def _verify_board_for_read(slug: str) -> tuple[int, _BoardReadTarget]:
    """Validate slug, canonical storage root, board_exists, board.json, and regular kanban.db."""
    try:
        slug = host_store.validate_board_slug(slug)
    except host_store.HostStorageError as exc:
        raise HostBoardError(exc.code, str(exc)) from exc
    try:
        host_store.check_kanban_storage_root()
    except host_store.HostStorageError as exc:
        raise HostBoardError(
            exc.code,
            f"Board read refused: {exc}",
            detail=str(exc),
        ) from exc
    bdir = kanban_db.board_dir(slug)
    try:
        bfd, bst = host_store.open_board_dir_fd(bdir)
    except host_store.HostStorageError as exc:
        raise HostBoardError(exc.code, str(exc)) from exc
    try:
        if not kanban_db.board_exists(slug):
            raise HostBoardError(
                "board_unavailable",
                f"Board does not exist: {slug!r}",
            )
        try:
            meta = host_store.read_board_json_strict(bfd, slug)
        except host_store.HostStorageError as exc:
            raise HostBoardError(exc.code, str(exc)) from exc
        expected_db = bdir / "kanban.db"
        resolved_db = kanban_db.kanban_db_path(slug)
        try:
            if resolved_db.parent.resolve() != bdir.resolve() or resolved_db.name != "kanban.db":
                raise HostBoardError(
                    "board_unavailable",
                    f"kanban_db_path({slug!r}) does not match {expected_db}",
                )
        except OSError as exc:
            raise HostBoardError(
                "board_unavailable",
                f"Unable to verify kanban.db path for {slug!r}: {exc}",
            ) from exc

        try:
            kst = os.lstat("kanban.db", dir_fd=bfd)
        except FileNotFoundError as exc:
            raise HostBoardError(
                "board_unavailable",
                f"kanban.db missing for board {slug!r}",
            ) from exc
        except OSError as exc:
            raise HostBoardError(
                "board_unavailable",
                f"Unable to lstat kanban.db for board {slug!r}: {exc}",
            ) from exc

        if not stat.S_ISREG(kst.st_mode):
            raise HostBoardError(
                "board_unavailable",
                f"kanban.db is not a regular file for board {slug!r}",
            )

        target = _BoardReadTarget(
            slug=slug,
            board_dir=bdir,
            db_path=expected_db,
            board_created_at=int(meta["created_at"]),
            board_dir_id=(bst.st_dev, bst.st_ino),
            db_file_id=(kst.st_dev, kst.st_ino),
        )
        return bfd, target
    except BaseException:
        os.close(bfd)
        raise


def _verify_board_identity_unchanged(before: _BoardReadTarget) -> None:
    """Confirm board_dir inode, kanban.db inode, and board.json identity stayed unchanged."""
    try:
        bfd, after = _verify_board_for_read(before.slug)
    except (HostBoardError, host_store.HostStorageError, OSError) as exc:
        raise HostBoardError(
            "board_replaced",
            f"Board {before.slug!r} disappeared or changed during read: {exc}",
        ) from exc
    os.close(bfd)

    if (
        after.board_dir_id != before.board_dir_id
        or after.db_file_id != before.db_file_id
        or after.board_created_at != before.board_created_at
    ):
        raise HostBoardError(
            "board_replaced",
            f"Board {before.slug!r} directory or database inode changed during snapshot",
        )


def list_approved_boards(policy_boards: Iterable[str]) -> tuple[str, ...]:
    """Return list_boards(include_archived=False) intersected with policy-approved named boards."""
    try:
        host_store.check_kanban_storage_root()
    except host_store.HostStorageError as exc:
        raise HostBoardError(
            exc.code,
            f"Board enumeration refused: {exc}",
            detail=str(exc),
        ) from exc

    approved_set: set[str] = set()
    for raw_slug in policy_boards:
        if type(raw_slug) is str and raw_slug != "default" and host_store.BOARD_SLUG_RE.fullmatch(raw_slug):
            approved_set.add(raw_slug)

    if not approved_set:
        return ()

    try:
        entries = kanban_db_boards.list_boards(include_archived=False)
    except Exception as exc:
        raise HostBoardError(
            "snapshot_unavailable",
            f"Unable to enumerate kanban boards: {exc}",
        ) from exc

    result: list[str] = []
    seen: set[str] = set()
    for entry in entries:
        if not isinstance(entry, Mapping):
            continue
        if entry.get("archived"):
            continue
        slug = entry.get("slug")
        if (
            type(slug) is str
            and slug != "default"
            and slug in approved_set
            and slug not in seen
        ):
            seen.add(slug)
            result.append(slug)
    return tuple(result)


def _connect_readonly(db_path: Path) -> sqlite3.Connection:
    uri = read_only_db_uri(db_path)
    try:
        conn = sqlite3.connect(uri, uri=True, timeout=5, isolation_level=None)
    except sqlite3.Error as exc:
        raise HostBoardError(
            "snapshot_unavailable",
            f"Unable to open read-only board database {db_path}: {exc}",
        ) from exc

    try:
        conn.execute("PRAGMA query_only = 1")
        qrow = conn.execute("PRAGMA query_only").fetchone()
        qval = int(qrow[0]) if qrow and qrow[0] is not None else 0
        if qval != 1:
            raise HostBoardError(
                "snapshot_unavailable",
                f"Expected PRAGMA query_only=1 on read-only board connection, got {qval!r}",
            )
        conn.row_factory = sqlite3.Row
        conn.text_factory = _lossy_utf8_text
        return conn
    except BaseException:
        try:
            conn.close()
        except sqlite3.Error:
            pass
        raise


@contextmanager
def open_readonly_board_connection(slug: str) -> Iterator[sqlite3.Connection]:
    """Open a validated read-only SQLite connection (read_only_db_uri, query_only=1, Row, lossy text_factory)."""
    bfd, target = _verify_board_for_read(slug)
    os.close(bfd)
    conn = _connect_readonly(target.db_path)
    try:
        yield conn
    finally:
        try:
            conn.close()
        except sqlite3.Error:
            pass


def _build_task_row(row: sqlite3.Row) -> card_predicate.TaskRow:
    raw_goal = _row_get(row, "goal_mode", 0)
    goal_val = False if raw_goal is None else raw_goal
    return card_predicate.TaskRow(
        id=_row_get(row, "id"),
        status=_row_get(row, "status"),
        assignee=_row_get(row, "assignee"),
        tenant=_row_get(row, "tenant"),
        current_run_id=_row_get(row, "current_run_id"),
        claim_lock=_row_get(row, "claim_lock"),
        worker_pid=_row_get(row, "worker_pid"),
        scheduled_until=_row_get(row, "scheduled_until"),
        goal_mode=goal_val,
        workflow_template_id=_row_get(row, "workflow_template_id"),
        claim_expires_at=_row_get(row, "claim_expires"),
        source=_row_get(row, "source"),
    )


def _build_run_row(row: sqlite3.Row) -> card_predicate.RunRow:
    return card_predicate.RunRow(
        id=_row_get(row, "id"),
        task_id=_row_get(row, "task_id"),
        status=_row_get(row, "status"),
        profile=_row_get(row, "profile"),
        claim_lock=_row_get(row, "claim_lock"),
        started_at=_row_get(row, "started_at"),
        ended_at=_row_get(row, "ended_at"),
        outcome=_row_get(row, "outcome"),
        worker_pid=_row_get(row, "worker_pid"),
        started_at_ns=_row_get(row, "started_at_ns"),
        source=_row_get(row, "source"),
    )


def _build_comment_row(row: sqlite3.Row) -> card_predicate.CommentRow:
    return card_predicate.CommentRow(
        id=_row_get(row, "id"),
        task_id=_row_get(row, "task_id"),
        author=_row_get(row, "author"),
        body=_row_get(row, "body"),
        created_at=_row_get(row, "created_at"),
        created_at_ns=_row_get(row, "created_at_ns"),
    )


def _read_snapshots_impl(
    slug: str,
    *,
    task_id: str | None = None,
    expected_tenant: Any = _UNSET,
) -> tuple[card_predicate.CardSnapshot, ...]:
    """Shared single-transaction BEGIN DEFERRED...ROLLBACK reader with before/after inode checks."""
    bfd, before = _verify_board_for_read(slug)
    os.close(bfd)

    conn = _connect_readonly(before.db_path)
    snapshots: list[card_predicate.CardSnapshot] = []
    try:
        in_txn = False
        try:
            conn.execute("BEGIN DEFERRED")
            in_txn = True

            if task_id is not None:
                task_rows = conn.execute(
                    "SELECT * FROM tasks WHERE id = ?",
                    (task_id,),
                ).fetchall()
            else:
                task_rows = conn.execute(
                    "SELECT * FROM tasks WHERE status = 'running' ORDER BY id ASC"
                ).fetchall()

            for trow in task_rows:
                task = _build_task_row(trow)
                tid = task.id
                run_rows = conn.execute(
                    "SELECT * FROM task_runs WHERE task_id = ? ORDER BY id ASC",
                    (tid,),
                ).fetchall()
                comment_rows = conn.execute(
                    "SELECT * FROM task_comments WHERE task_id = ? ORDER BY id ASC",
                    (tid,),
                ).fetchall()
                parent_rows = conn.execute(
                    "SELECT l.parent_id FROM task_links l "
                    "LEFT JOIN tasks p ON p.id = l.parent_id "
                    "WHERE l.child_id = ? "
                    "  AND (p.status IS NULL OR p.status NOT IN ('done', 'archived')) "
                    "ORDER BY l.parent_id ASC",
                    (tid,),
                ).fetchall()

                snap_tenant = task.tenant if expected_tenant is _UNSET else expected_tenant
                snapshots.append(
                    card_predicate.CardSnapshot(
                        board_identity=before.slug,
                        tenant=snap_tenant,
                        task=task,
                        runs=tuple(_build_run_row(r) for r in run_rows),
                        comments=tuple(_build_comment_row(c) for c in comment_rows),
                        unsatisfied_parents=tuple(
                            str(_lossy_value(p["parent_id"])) for p in parent_rows
                        ),
                        board_archived=False,
                    )
                )
        except sqlite3.Error as exc:
            raise HostBoardError(
                "snapshot_unavailable",
                f"Read-only snapshot query failed for board {before.slug!r}: {exc}",
            ) from exc
        finally:
            if in_txn:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
    finally:
        try:
            conn.close()
        except sqlite3.Error:
            pass

    _verify_board_identity_unchanged(before)
    return tuple(snapshots)


def read_board_snapshots(slug: str) -> tuple[card_predicate.CardSnapshot, ...]:
    """Read consistent read-only CardSnapshots for running tasks on a named board."""
    return _read_snapshots_impl(slug, task_id=None, expected_tenant=_UNSET)


def revalidate_card_snapshot(
    board_identity: str,
    tenant: str | None,
    task_id: str,
) -> card_predicate.CardSnapshot | None:
    """Revalidate one (board, tenant, task) using the exact same read-only snapshot code."""
    if type(task_id) is not str or not task_id.strip():
        raise HostBoardError(
            "snapshot_unavailable",
            f"Invalid task_id for revalidation: {task_id!r}",
        )
    snaps = _read_snapshots_impl(
        board_identity,
        task_id=task_id,
        expected_tenant=tenant,
    )
    if not snaps:
        return None
    return snaps[0]


def make_snapshot_provider(
    slug: str,
) -> Callable[[], tuple[card_predicate.CardSnapshot, ...]]:
    """Build an OfflineScanRuntime snapshot_provider callable for one board."""
    try:
        validated = host_store.validate_board_slug(slug)
    except host_store.HostStorageError as exc:
        raise HostBoardError(exc.code, str(exc)) from exc

    def _provide() -> tuple[card_predicate.CardSnapshot, ...]:
        return read_board_snapshots(validated)

    return _provide


def make_snapshot_revalidator(
    *,
    expected_slug: str | None = None,
) -> Callable[[str, str | None, str], card_predicate.CardSnapshot | None]:
    """Build an OfflineScanRuntime snapshot_revalidator callable."""
    if expected_slug is not None:
        try:
            pinned: str | None = host_store.validate_board_slug(expected_slug)
        except host_store.HostStorageError as exc:
            raise HostBoardError(exc.code, str(exc)) from exc
    else:
        pinned = None

    def _revalidate(
        board_identity: str,
        tenant: str | None,
        task_id: str,
    ) -> card_predicate.CardSnapshot | None:
        if pinned is not None and board_identity != pinned:
            raise HostBoardError(
                "board_unavailable",
                f"Revalidator board mismatch: expected {pinned!r}, got {board_identity!r}",
            )
        return revalidate_card_snapshot(board_identity, tenant, task_id)

    return _revalidate


def dispatch_in_gateway_enabled(config: Mapping[str, Any] | None = None) -> bool:
    """Return merged-config truthiness of kanban.dispatch_in_gateway.

    Uses merged load_config_readonly() with get('dispatch_in_gateway', True) truthiness:
    absent key or truthy non-bool counts as enabled; env overrides are ignored as conservative.
    """
    cfg = config
    if cfg is None:
        try:
            cfg = load_config_readonly()
        except Exception:
            return True
    if not isinstance(cfg, Mapping):
        return True
    kanban = cfg.get("kanban")
    if not isinstance(kanban, Mapping):
        return True
    return bool(kanban.get("dispatch_in_gateway", True))


def check_dispatcher_guard() -> tuple[bool, str]:
    """Two-part dispatcher guard. Never touches native dispatch lock files.

    (a) Process env pins unset (HERMES_KANBAN_TASK, HERMES_KANBAN_DB, HERMES_KANBAN_HOME, HERMES_KANBAN_BOARD).
    (b) Merged load_config_readonly()['kanban'] has dispatch_in_gateway is False and
        reconcile_orphans is False (strict bool False, ignoring env overrides).
    """
    for env_var in _GUARD_ENV_PINS:
        if os.environ.get(env_var):
            return (False, f"env_pin_set:{env_var}")

    try:
        cfg = load_config_readonly()
    except Exception:
        return (False, "dispatcher_config_unavailable")

    if not isinstance(cfg, Mapping):
        return (False, "dispatcher_config_unavailable")

    kanban = cfg.get("kanban")
    if not isinstance(kanban, Mapping):
        return (False, "dispatcher_config_invalid")

    if dispatch_in_gateway_enabled(cfg):
        return (False, "dispatch_in_gateway_enabled")

    if kanban.get("dispatch_in_gateway") is not False:
        return (False, "dispatch_in_gateway_not_false")

    reconcile_orphans = kanban.get("reconcile_orphans", True)
    if bool(reconcile_orphans):
        return (False, "reconcile_orphans_enabled")

    if reconcile_orphans is not False:
        return (False, "reconcile_orphans_not_false")

    return (True, "ok")


def _write_runner_record_atomic(lfd: int, record: dict[str, Any]) -> None:
    """Atomically write runner.json (mode 0600) inside the leaf via a dedicated .runner.<16hex>.tmp temp.

    Staging runner.json through an O_EXCL 64-bit random '.runner.<16hex>.tmp' file inside the leaf
    preserves full atomicity and 0600 mode while host_store.py tolerates vanishing ENOENT for
    exactly the two dedicated staging temp patterns ('.scan-status.<16hex>.tmp' and
    '.runner.<16hex>.tmp') and still runs full lstat checks on any present file.
    """
    raw = (json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | host_store.o_nofollow() | host_store.o_cloexec()

    tmp_name: str | None = None
    fd: int | None = None
    for _ in range(8):
        candidate = f".runner.{secrets.token_hex(8)}.tmp"
        try:
            fd = os.open(candidate, flags, 0o600, dir_fd=lfd)
            tmp_name = candidate
            break
        except FileExistsError:
            continue
        except OSError as exc:
            raise HostBoardError(
                "storage_permissions",
                f"Unable to create staging temp file for {RUNNER_RECORD_NAME}: {exc}",
            ) from exc

    if fd is None or tmp_name is None:
        raise HostBoardError(
            "storage_permissions",
            f"Unable to allocate unique staging temp file for {RUNNER_RECORD_NAME}",
        )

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
        os.replace(tmp_name, RUNNER_RECORD_NAME, src_dir_fd=lfd, dst_dir_fd=lfd)
    except BaseException as exc:
        try:
            os.unlink(tmp_name, dir_fd=lfd)
        except OSError:
            pass
        if isinstance(exc, OSError):
            raise HostBoardError(
                "storage_permissions",
                f"Unable to atomically replace {RUNNER_RECORD_NAME}: {exc}",
            ) from exc
        raise


def acquire_board_runner_lock(
    slug: str,
    *,
    profile: str,
    instance: str | None = None,
    clock: Callable[[], int | float] | None = None,
) -> RunnerLockResult:
    """Acquire per-board exclusive non-blocking flock on <leaf>/runner.lock and write runner.json."""
    if type(profile) is not str or not profile.strip():
        raise ValueError("profile must be a non-empty string")
    clean_profile = profile.strip()
    if instance is None:
        clean_instance = uuid.uuid4().hex
    elif type(instance) is str and instance.strip():
        clean_instance = instance.strip()
    else:
        raise ValueError("instance must be a non-empty string or None")

    since = int(clock()) if clock is not None else int(time.time())

    bfd, target = _verify_board_for_read(slug)
    try:
        try:
            lfd, _lst = host_store.open_or_create_leaf_fd(bfd, create=True)
        except host_store.HostStorageError as exc:
            raise HostBoardError(exc.code, str(exc)) from exc
        try:
            try:
                host_store.ensure_leaf_file_0600(lfd, RUNNER_LOCK_NAME)
            except host_store.HostStorageError as exc:
                raise HostBoardError(exc.code, str(exc)) from exc
            lock_flags = os.O_RDWR | host_store.o_nofollow() | host_store.o_cloexec()
            try:
                lock_fd = os.open(RUNNER_LOCK_NAME, lock_flags, dir_fd=lfd)
            except OSError as exc:
                raise HostBoardError(
                    "storage_permissions",
                    f"Unable to open {RUNNER_LOCK_NAME}: {exc}",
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
                ):
                    raise HostBoardError(
                        "storage_permissions",
                        (
                            f"{RUNNER_LOCK_NAME} failed permission/link/ownership check: "
                            f"mode={oct(st.st_mode)} uid={st.st_uid} nlink={st.st_nlink}"
                        ),
                    )
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    locked = True
                except BlockingIOError:
                    os.close(lock_fd)
                    return RunnerLockResult(acquired=False, reason="runner_contended")
                except OSError as exc:
                    if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
                        os.close(lock_fd)
                        return RunnerLockResult(acquired=False, reason="runner_contended")
                    raise HostBoardError(
                        "storage_permissions",
                        f"Unable to flock {RUNNER_LOCK_NAME}: {exc}",
                    ) from exc

                record: dict[str, Any] = {
                    "v": RUNNER_RECORD_VERSION,
                    "profile": clean_profile,
                    "instance": clean_instance,
                    "since": since,
                }
                _write_runner_record_atomic(lfd, record)

                leaf_dir = target.board_dir / host_store.LEAF_DIR_NAME
                lease = BoardRunnerLease(
                    slug=target.slug,
                    profile=clean_profile,
                    instance=clean_instance,
                    since=since,
                    leaf_dir=leaf_dir,
                    lock_fd=lock_fd,
                    record=record,
                )
                return RunnerLockResult(
                    acquired=True,
                    reason="ok",
                    lease=lease,
                    record=dict(record),
                )
            except BaseException:
                if locked:
                    try:
                        fcntl.flock(lock_fd, fcntl.LOCK_UN)
                    except OSError:
                        pass
                try:
                    os.close(lock_fd)
                except OSError:
                    pass
                raise
        finally:
            os.close(lfd)
    finally:
        os.close(bfd)


def read_runner_record(slug: str) -> dict[str, Any] | None:
    """Safely read and validate <leaf>/runner.json if present; returns None if absent or invalid."""
    bfd, _target = _verify_board_for_read(slug)
    try:
        try:
            lfd, _lst = host_store.open_or_create_leaf_fd(bfd, create=False)
        except host_store.HostStorageError:
            return None
        try:
            flags = os.O_RDONLY | host_store.o_nofollow() | host_store.o_cloexec()
            try:
                rfd = os.open(RUNNER_RECORD_NAME, flags, dir_fd=lfd)
            except FileNotFoundError:
                return None
            except OSError:
                return None
            try:
                st = os.fstat(rfd)
                euid = os.geteuid()
                if (
                    not stat.S_ISREG(st.st_mode)
                    or st.st_uid != euid
                    or (st.st_mode & 0o077) != 0
                    or st.st_nlink != 1
                ):
                    return None
                chunks: list[bytes] = []
                while True:
                    chunk = os.read(rfd, 65536)
                    if not chunk:
                        break
                    chunks.append(chunk)
                parsed = json.loads(b"".join(chunks).decode("utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                return None
            finally:
                os.close(rfd)
        finally:
            os.close(lfd)
    finally:
        os.close(bfd)

    if (
        not isinstance(parsed, dict)
        or set(parsed.keys()) != {"v", "profile", "instance", "since"}
        or parsed.get("v") != RUNNER_RECORD_VERSION
        or type(parsed.get("profile")) is not str
        or not parsed["profile"].strip()
        or type(parsed.get("instance")) is not str
        or not parsed["instance"].strip()
        or type(parsed.get("since")) is not int
    ):
        return None
    return parsed


def check_assignee_gate_compat(dispatch_module: Any = None) -> tuple[bool, str]:
    """Compat detector for private hermes_cli.kanban_db_dispatch._profile_exists_fn."""
    mod = kanban_db_dispatch if dispatch_module is None else dispatch_module
    fn = getattr(mod, "_profile_exists_fn", None)
    if fn is None or not callable(fn):
        return (False, "assignee_gate_incompatible")
    try:
        sig = inspect.signature(fn)
        sig.bind()
    except (TypeError, ValueError):
        return (False, "assignee_gate_incompatible")
    return (True, "ok")


class AssigneeGate:
    """Per-tick fail-closed wrapper over native _profile_exists_fn()."""

    def __init__(
        self,
        *,
        predicate: Callable[[str], bool] | None,
        reason: str,
        detail: str | None = None,
    ) -> None:
        self._predicate = predicate
        self.available = predicate is not None
        self.reason = reason
        self.detail = detail

    def check(self, assignee: str | None) -> AssigneeGateDecision:
        if self._predicate is None:
            return AssigneeGateDecision(
                allowed=False,
                reason="assignee_gate_unavailable",
                detail=self.detail,
            )
        if type(assignee) is not str or not assignee.strip():
            return AssigneeGateDecision(
                allowed=False,
                reason="assignee_not_claimable",
                detail="empty_assignee",
            )
        try:
            verdict = self._predicate(assignee)
        except Exception as exc:
            return AssigneeGateDecision(
                allowed=False,
                reason="assignee_gate_unavailable",
                detail=f"predicate_exception:{type(exc).__name__}",
            )
        if type(verdict) is not bool:
            return AssigneeGateDecision(
                allowed=False,
                reason="assignee_gate_unavailable",
                detail="assignee_gate_incompatible",
            )
        if verdict:
            return AssigneeGateDecision(allowed=True, reason="ok")
        return AssigneeGateDecision(allowed=False, reason="assignee_not_claimable")


def build_assignee_gate(dispatch_module: Any = None) -> AssigneeGate:
    """Build per-tick fail-closed AssigneeGate from native _profile_exists_fn()."""
    mod = kanban_db_dispatch if dispatch_module is None else dispatch_module
    compat_ok, compat_reason = check_assignee_gate_compat(mod)
    if not compat_ok:
        return AssigneeGate(
            predicate=None,
            reason="assignee_gate_unavailable",
            detail=compat_reason,
        )

    fn = getattr(mod, "_profile_exists_fn")
    try:
        predicate = fn()
    except Exception as exc:
        return AssigneeGate(
            predicate=None,
            reason="assignee_gate_unavailable",
            detail=f"gate_exception:{type(exc).__name__}",
        )

    if predicate is None:
        return AssigneeGate(
            predicate=None,
            reason="assignee_gate_unavailable",
            detail="native_gate_returned_none",
        )

    if not callable(predicate):
        return AssigneeGate(
            predicate=None,
            reason="assignee_gate_unavailable",
            detail="assignee_gate_incompatible",
        )

    try:
        inspect.signature(predicate).bind("probe")
    except (TypeError, ValueError):
        return AssigneeGate(
            predicate=None,
            reason="assignee_gate_unavailable",
            detail="assignee_gate_incompatible",
        )

    return AssigneeGate(predicate=predicate, reason="ok")
