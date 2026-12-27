# hermes-kanban-manual

Manage cards on your existing Hermes Kanban board without launching workers.
You decide when work starts, pauses, resumes and finishes. The optional
watchdog sends reminders but never changes card status.

## Install

Tested on Linux with Hermes Agent 1.0.8 and Python 3.14. The plugin uses
internal Hermes APIs and `fcntl`. Check compatibility before upgrading Hermes.

Disable automatic dispatch in `config.yaml` on every Gateway sharing the board:

```yaml
kanban:
  dispatch_in_gateway: false
  reconcile_orphans: false
```

Stop any standalone dispatcher and restart the Gateways when it is safe to
interrupt existing work. The plugin refuses writes while the dispatcher lock is held.
It cannot prevent another dispatcher from starting later.

Install from the default branch, or add `--ref COMMIT_SHA` to the install
command with a full 40-character commit ID to pin a reviewed revision.

```sh
hermes plugins install u1-liquid/hermes-kanban-manual --no-enable
hermes plugins doctor hermes-kanban-manual --ci
hermes plugins enable hermes-kanban-manual --no-allow-tool-override
```

## Work with a card

Start a fresh session as the assigned profile with the `kanban` toolset enabled.
Every call needs `board` (a named board other than `default`) and `task_id`.

| Tool | Action |
| --- | --- |
| `kanban_start` | Start a ready card and save the returned `run_id`. |
| `kanban_pause` | Pass the current `run_id` to pause indefinitely. This does not stop a process. |
| `kanban_resume` | Resume a paused card and save the **new** `run_id`. |
| `kanban_finish` | Pass the current `run_id` and a one-line `summary` of verified work. |

If a transition fails, check the board before retrying. Manual tools do not
support managed workflows, goal mode or timed waits. Finishing can also fail
if the card has a publication contract or child links, or if completion would
recalculate readiness for pending, blocked or timed cards.

## Optional reminders

The watchdog checks running cards on connection and every **10 minutes**.
After **15 minutes** without new progress, the next eligible scan notifies
the board's orchestrator. Monitoring follows the card across Gateway restarts,
regardless of whether work started via Slack, A2A or the CLI.

**Report progress.** The current owner can call `kanban_progress` with
`run_id` and `evidence`, or post a comment like this for run `42`:

```text
[manual-progress run=42] Fixed the import error. The offline suite now passes.
```

The calling agent judges the meaning of the update. The plugin ignores
ordinary comments and repeated evidence. `kanban_manual_heartbeat` records a
verified inspection without resetting the timer or renewing a claim.

**Hand off work.** `kanban_handoff` records a handoff but does not send an
immediate message. The recipient's plugin can send a reminder after 15 minutes.
The recipient uses `kanban_ack` with the run and handoff IDs to stop reminders.
Delivery alone does not count as acknowledgement.

### Configure reminders

Use one multiplex Gateway launched from the default profile. Set
`gateway.multiplex_profiles: true` and `plugins.isolation: in_process`.
Set `kanban.orchestrator_profile` in the default profile and confirm that the
Gateway serves the orchestrator and all recipients.

On each participating profile, set `plugins.entries.hermes-kanban-manual.settings.policy`.
This example enables activity tools for one board, without message delivery:

```yaml
version: 2
boards:
  - board: example
    tenant: example
    activity_tools: true
    h1_recipients: []
```

Match the tenant to the cards and list allowed recipient profiles in
`h1_recipients`. For delivery, each receiving profile needs an approved
`allow_gateway_injection: true` setting and a `self_delivery.origin` pointing
to a dedicated DM with a prior human message. Test routing and acknowledgement
on a test board before enabling live reminders.

## Development

From the repository root, use an isolated environment with Hermes Agent and
its dependencies installed. See the [CI workflow](.github/workflows/tests.yml)
for the host version and setup.

```sh
python -m unittest discover -s tests -p 'test_*.py' -v
python -m unittest discover -s tests/host -p 'test_host_*.py' -v
hermes plugins doctor . --ci
```
