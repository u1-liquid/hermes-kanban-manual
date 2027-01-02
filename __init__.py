"""Explicit lifecycle operations for Gateway-owned cards and separable H1/activity/scan wiring. No dispatch loop."""
import fcntl
import json
import logging
import os
import re
import unicodedata
from functools import partial

from hermes_cli import kanban_db as db
from hermes_cli.config import load_config_readonly
from hermes_cli.kanban_db_connect import connect_closing
from hermes_cli.kanban_db_schedule import schedule_task
from hermes_cli.profiles import current_profile_name

_BOARD_RE = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
_TASK_ID_RE = re.compile(r"^t_[a-f0-9]+$")
_logger = logging.getLogger(__name__)


class Refused(Exception):
    pass


def require(condition, message):
    if not condition:
        raise Refused(message)


def _bind_claim(conn, owner, run):
    from gateway.session_context import bound_session_env, bound_session_key

    key = bound_session_key()
    sid = bound_session_env('HERMES_SESSION_ID')
    platform = bound_session_env('HERMES_SESSION_PLATFORM')
    if (not key or not sid or not platform
            or bound_session_env('HERMES_SESSION_PROFILE') not in ('', owner)):
        return
    # The creator session belongs to the task, not to this claim. Never replace
    # metadata written by another producer between the claim and readback.
    with db.write_txn(conn):
        conn.execute(
            "UPDATE task_runs SET metadata=? WHERE id=? AND task_id=? AND profile=? "
            "AND status='running' AND ended_at IS NULL AND claim_lock=? AND metadata IS NULL "
            "AND EXISTS (SELECT 1 FROM tasks WHERE id=? AND current_run_id=task_runs.id)",
            (json.dumps({'manual_session': [key, sid, platform]}), run.id, run.task_id,
             owner, run.claim_lock, run.task_id),
        )


def change(conn, action, args):
    key = args['task_id']
    owner = current_profile_name('')
    token = 'manual:' + owner
    task = db.get_task(conn, key)
    require(task and owner and task.assignee == owner, 'Check task and current profile')
    require(not (task.worker_pid or task.goal_mode or task.workflow_template_id or task.scheduled_until is not None), 'Managed or timed task')
    require(not db.unsatisfied_parents(conn, key), 'Unfinished parent')
    if action in ('start', 'resume'):
        require(not task.claim_lock and not task.current_run_id, 'Existing run')
        if action == 'resume':
            require(task.status == 'scheduled' and db.unblock_task(conn, key), 'Expected indefinite wait')
        else:
            require(task.status == 'ready', 'Expected ready')
        claimed = db.claim_task(conn, key, claimer=token, expect_assignee=owner)
        require(claimed, 'Claim failed; recheck card before retry')
        expected = 'running'
    else:
        run = args.get('run_id')
        require(task.status == 'running' and task.claim_lock == token and type(run) is int and task.current_run_id == run, 'Expected current manual run')
        if action == 'pause':
            require(schedule_task(conn, key, reason='Manual pause', expected_run_id=run), 'Pause failed')
            expected = 'scheduled'
        else:
            text = args.get('summary', '').strip()
            # Normalize only for detection: changing URL characters can change the target.
            normalized = unicodedata.normalize('NFKC', text).casefold()
            require(text and text.isprintable() and 'scheduled_until' not in normalized,
                    'Use a nonempty printable summary without wake markers')
            require(task.completion_contract in (None, 'local-only'), 'Publication contract requires separate verification')
            # Native completion recalculates readiness across the board.
            require(not db.child_ids(conn, key) and not any(t.status in ('todo', 'blocked') or t.scheduled_until is not None for t in db.list_tasks(conn)), 'Check dependent or timed cards before native completion')
            require(db.complete_task(conn, key, summary=text, result=text, expected_run_id=run), 'Completion failed')
            expected = 'done'
    after = db.get_task(conn, key)
    require(after.status == expected and after.assignee == owner and not after.worker_pid, 'Readback mismatch')
    if expected == 'running':
        require(after.claim_lock == token and after.current_run_id == claimed.current_run_id, 'Run changed')
        run_row = db.get_run(conn, after.current_run_id)
        require(
            run_row is not None
            and run_row.status == 'running'
            and run_row.ended_at is None
            and run_row.profile == owner,
            'Run readback mismatch',
        )
        _bind_claim(conn, owner, run_row)
    else:
        require(not after.current_run_id and after.scheduled_until is None, 'Unexpected active run or timer')
    return dict(ok=True, board=args['board'], task_id=key, status=after.status, run_id=after.current_run_id)


def handle(action, args, **kwargs):
    del kwargs
    try:
        board = args.get('board', '')
        require(board != 'default' and _BOARD_RE.fullmatch(board) and _TASK_ID_RE.fullmatch(args.get('task_id', '')), 'Explicit named board and task required')
        require(not os.getenv('HERMES_KANBAN_TASK') and not os.getenv('HERMES_KANBAN_DB'), 'Worker or DB override')
        config = load_config_readonly().get('kanban', {})
        require(config.get('dispatch_in_gateway') is False and config.get('reconcile_orphans') is False, 'Disable dispatch and orphan reconciliation first')
        require(db.board_exists(board) and db.kanban_db_path(board).is_file(), 'Unknown board')
        with (db.kanban_home() / 'kanban' / '.dispatcher.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with connect_closing(board=board) as conn:
                result = change(conn, action, args)
        return json.dumps(result)
    except BlockingIOError:
        return json.dumps(dict(ok=False, error='Dispatcher or another operation holds lock'))
    except Refused as error:
        return json.dumps(dict(ok=False, error=str(error)))
    except Exception as error:
        return json.dumps(dict(ok=False, error=type(error).__name__ + ': check board before retry'))


def register(ctx):
    for action, note in [('start', 'ready to running'), ('pause', 'running to indefinite scheduled'), ('resume', 'indefinite scheduled to running'), ('finish', 'verified running work to done; URLs allowed in printable summaries, no wake markers; use kanban_handoff -> inspect -> kanban_ack when reporting to a named recipient (optional, not mandatory at every finish)')]:
        name = 'kanban_' + action
        description = 'Record own manual work only; never starts a worker: ' + note
        fields = {'board': {'type': 'string'}, 'task_id': {'type': 'string'}}
        if action in ('pause', 'finish'):
            fields['run_id'] = {'type': 'integer'}
        if action == 'finish':
            fields['summary'] = {'type': 'string'}
        schema = dict(name=name, description=description, parameters=dict(type='object', properties=fields, required=list(fields), additionalProperties=False))
        ctx.register_tool(name=name, toolset='kanban', handler=partial(handle, action), description=description, schema=schema)
    offline_runtime = None
    try:
        from .host_driver import wire_host_driver
        registration = wire_host_driver(ctx)
        offline_runtime = registration.tool_runtime
    except Exception:
        _logger.exception("Host driver wiring failed during register")
    from .watchdog import register_h1_tools
    register_h1_tools(ctx, offline_runtime=offline_runtime, register_unload=False)
