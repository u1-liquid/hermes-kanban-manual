# hermes-kanban-manual

Record work on a Hermes Kanban board without launching a worker. The plugin adds four tools to the `kanban` toolset. It does not replace the dashboard or disable the dispatcher itself.

## Setup

Tested on Linux with Hermes Agent 1.0.8 and Python 3.14. The plugin uses Hermes internal APIs and `fcntl`. Check compatibility before upgrading Hermes.

For every Gateway sharing the board, set these options in `config.yaml`:

```yaml
kanban:
  dispatch_in_gateway: false
  reconcile_orphans: false
```

Restart the affected Gateways when existing work can safely stop. Stop any independent dispatcher. The plugin refuses writes while the dispatcher lock is held. It does not prevent another process from starting a dispatcher later.

To follow the default branch, install the Git repository without a revision pin:

```sh
hermes plugins install u1-liquid/hermes-kanban-manual --no-enable
hermes plugins doctor hermes-kanban-manual --ci
hermes plugins enable hermes-kanban-manual --no-allow-tool-override
hermes plugins auto-update
```

The last command reports the Gateway update policy. Check `hermes plugins check-updates --json` for Git tracking. To pin a reviewed revision instead, replace `COMMIT_SHA` with its full 40-character Git commit ID:

```sh
hermes plugins install u1-liquid/hermes-kanban-manual --ref COMMIT_SHA --no-enable
hermes plugins doctor hermes-kanban-manual --ci
hermes plugins enable hermes-kanban-manual --no-allow-tool-override
```

Start a fresh session with the Kanban toolset enabled. Use the profile assigned to the card. All calls require `board` (a named board other than `default`) and `task_id`.

- `kanban_start`: mark a ready card as running. Save the returned `run_id`.
- `kanban_pause`: pass the current `run_id` to park the card without a wake deadline. This does not stop a process.
- `kanban_resume`: resume an indefinitely scheduled card and save the new `run_id`. If interrupted between unblocking and claiming, check whether the card is ready before using `kanban_start`.
- `kanban_finish`: pass the current `run_id` and a nonempty, printable, single-line `summary`. URLs and Markdown links are allowed. Do not include `SCHEDULED_UNTIL` wake markers. Distinguish references from delivered PRs. Links do not replace required checks. Only finish verified work.

Native claims still have an expiry timestamp. These tools do not renew claims or monitor processes. They reject managed workflows, goal mode and timed waits. Finish also rejects publication contracts, child links, or boards with pending todo, blocked or timed cards because native completion recalculates readiness across the board. Inspect the board on errors rather than forcing a transition.

## Test

From the project root, use a Python environment containing Hermes Agent:

```sh
python -m unittest discover -s tests
hermes plugins doctor . --ci
```

The tests create a temporary board and use the current profile name. They do not require a running Gateway.
