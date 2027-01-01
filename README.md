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

The watchdog checks running cards on connection and every **10 minutes**
while connected. After **15 minutes** without new progress, a card that
isn't on hold is stale. The next eligible scan requests a check in the
Gateway session that started or resumed the current manual run. The watchdog
never changes card state, resumes work or repeats unanswered questions.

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
This example enables activity tools for one board:

```yaml
version: 2
boards:
  - board: example
    tenant: example
    activity_tools: true
```

Match the tenant to the cards and grant `allow_gateway_injection: true` to
each participating profile. Reload after policy changes. `kanban_start` and
`kanban_resume` record the claimant's Gateway session key, ID and platform in the run metadata,
not the creator's session field. Stale checks never fall back to an observer,
creator or configured DM. Unbound runs cannot receive them. An expired claim
still matching the current manual run permits read-only inspection only.
The watchdog does not renew the lease or issue a heartbeat slot on expiry.

Only independent handoff reminders need a verified `self_delivery.origin`
pointing to the recipient's dedicated DM with a prior human message. The
orchestrator's `self_delivery_unconfigured` status is not a claimant receipt.
Test on a test board first: Gateway resolves a session key at dispatch, so a
queued check can reach a replacement session after `/new` as an opaque message.
The plugin withholds the card context when the session ID has changed. Ordinary
progress and replies remain visible in the original conversation. All transports
use the same existing-session injection path. Offline end-to-end coverage is for
Slack, not every transport. On request/reply transports an overlapping RPC can
receive the watchdog turn's reply instead of its own.

An unpublished Gateway injector can defer a check before submission. Once
called, a false return or exception leaves delivery unknown; the watchdog
does not retry that uncertain attempt. A true return still needs an exact
receipt. For stale checks this confirms validation in the owner's turn hook,
not subsequent agent action. Before upgrading, inspect existing `gateway_injection_unavailable`
retries: older versions could record an uncertain call as a non-send. The
plugin does not migrate or reset those records.

## Development

From the repository root, use an isolated environment with Hermes Agent and
its dependencies installed. See the [CI workflow](.github/workflows/tests.yml)
for the host version and setup.

```sh
python -m unittest discover -s tests -p 'test_*.py' -v
python -m unittest discover -s tests/host -p 'test_host_*.py' -v
hermes plugins doctor . --ci
```
