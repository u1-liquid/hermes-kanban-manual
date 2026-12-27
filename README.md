# hermes-kanban-manual

Start, pause, resume and finish cards on your existing Hermes Kanban board.
You keep the dashboard and card history. The plugin records your decisions
without launching workers or controlling their processes.

An optional watchdog reminds you about inactive cards and unacknowledged
handoffs. It never changes a card's status.

[Install](#install) · [Work with a card](#work-with-a-card) · [Reminders](#reminders) · [Operator setup](#operator-setup) · [Tests](#tests)

## Install

Tested on Linux with Hermes Agent 1.0.8 and Python 3.14. The plugin uses
`fcntl` and internal Hermes APIs. Check compatibility before upgrading Hermes.

### Disable automatic dispatch

Set both options in `config.yaml` for **every Gateway sharing the board**:

```yaml
kanban:
  dispatch_in_gateway: false
  reconcile_orphans: false
```

Stop any standalone dispatcher and restart the affected Gateways when it is
safe to interrupt existing work. The plugin does not disable dispatchers or
prevent another process from starting one later.
The plugin refuses writes while the dispatcher lock is held.

### Install and enable the plugin

To pin a reviewed revision, replace `COMMIT_SHA` with its full 40-character ID:

```sh
hermes plugins install u1-liquid/hermes-kanban-manual --ref COMMIT_SHA --no-enable
```

To track the default branch instead, omit the pin:

```sh
hermes plugins install u1-liquid/hermes-kanban-manual --no-enable
```

After either install, run the checks and enable the plugin if they pass:

```sh
hermes plugins doctor hermes-kanban-manual --ci
hermes plugins enable hermes-kanban-manual --no-allow-tool-override
```

Use `hermes plugins auto-update` to view the Gateway's update policy and
`hermes plugins check-updates --json` to check Git tracking.

## Work with a card

Open a fresh session with the `kanban` toolset enabled as the assigned profile.
Pass `board` (a named board other than `default`) and `task_id` on every call.

| Tool | When to use it | Run ID |
| --- | --- | --- |
| `kanban_start` | Start a ready card. | Save the returned `run_id`. |
| `kanban_pause` | Park work indefinitely without stopping a process. | Pass the current `run_id`. |
| `kanban_resume` | Resume a card parked without a deadline. | Replace the old `run_id` with the new one. |
| `kanban_finish` | Close verified work with a `summary`. | Pass the current `run_id`. |

For example, if you pause run `42` and resume as run `43`, finish with `43`.
If a resume is interrupted, check the board first. Use `kanban_start` only if
the card is back in `ready`.

Write the finish summary on one nonempty, printable line. URLs and Markdown
links are welcome. Distinguish reference links from PRs you delivered, and
omit `SCHEDULED_UNTIL` markers. Links do not replace required checks.

<details>
<summary>Why did a transition fail?</summary>

- Check the assignee, current run and dispatcher settings. The manual safeguards
  (`HERMES_KANBAN_TASK` / `HERMES_KANBAN_DB`, `dispatch_in_gateway: false`, `reconcile_orphans: false`, and `.dispatcher.lock`) remain enforced before claiming.
- Manual tools reject managed workflows, goal mode and timed waits. Native
  claims still expire. The plugin does not renew them.
- `kanban_finish` rejects publication contracts and child links. Hermes
  recalculates readiness across the board on completion, so pending `todo`,
  blocked or timed cards can also prevent finishing. Inspect the board rather
  than forcing the transition.

</details>

## Reminders

The watchdog checks the board, not the session that started the work. It can
follow a run across Gateway restarts whether it began in Slack, through A2A
or from the CLI. The four manual tools work without the watchdog.

### Inactive cards

The watchdog scans on connection and every **10 minutes** thereafter. After
**15 minutes** without new progress, the next eligible scan rechecks the card
and notifies the board's orchestrator. A run started at 10:00 with scans at
10:10 and 10:20 first qualifies at 10:20 if nothing changes.

Scans skip holds, pending approvals, unmet dependencies, scheduled or archived
work and ambiguous runs. Expired claims alone do not trigger a reminder.

The current owner can use `kanban_progress` with `run_id` and `evidence`, or
post a marked comment after the run starts. For run `42`:

```text
[manual-progress run=42] Fixed the import error. The offline suite now passes.
```

The caller decides what counts as meaningful progress. The plugin compares
whole payloads after Unicode normalization, case folding and whitespace
cleanup. It does not interpret prose or call a model. A punctuation change
can count as new evidence. Ordinary comments, repeats and heartbeats do not
reset the timer.

`kanban_manual_heartbeat` records a `note` after a verified inspection. It
requires the orchestrator to be the assignee and to use the same session,
board, tenant, card and run within 15 minutes. The inspection is single-use.
The plugin leaves Hermes's native `kanban_heartbeat` unchanged.

### Handoffs

1. The sender calls `kanban_handoff` with the board, task and run IDs,
   `request_id`, `recipient`, `report`, `summary`, `completed`, `remaining`
   and `next_action`. Save the `handoff_id`.
2. The plugin records the handoff **without sending an immediate message**.
   The first attempt counts as unavailable. The recipient's plugin can send
   a reminder after 15 minutes, with at most three attempts in total and at
   least 15 minutes between attempts. Unserved recipients get no fallback
   message through A2A.
3. The recipient calls `kanban_ack` with `board`, `task_id`, `run_id` and
   `handoff_id` to stop reminders. Delivery alone is not acknowledgement.

## Operator setup

Skip this section if you only need manual transitions. Without a valid policy
and matching profile, the optional tools return `unqualified_binding`.

### Configure the Gateway

- Run one Gateway from the default profile with `gateway.multiplex_profiles: true`
  and `plugins.isolation: in_process`. Check `served_profiles` in
  `gateway_state.json` for each participating profile.
- Leave `HERMES_PLUGIN_HOST_PROCESS`, `HERMES_KANBAN_TASK`, `HERMES_KANBAN_DB`,
  `HERMES_KANBAN_HOME` and `HERMES_KANBAN_BOARD` unset. Verify both dispatch
  settings above in the effective configuration for every profile.
- Set `kanban.orchestrator_profile` in the default profile. A board-specific
  `plugins.entries.hermes-kanban-manual.settings.boards.<slug>.orchestrator_profile`
  takes precedence. If the root configuration cannot be read, stale-card
  checks stop rather than reusing a cached destination.

### Choose boards and recipients

Set `plugins.entries.hermes-kanban-manual.settings.policy` on each participating
profile. This example enables activity tools for one board and tenant. It does
not configure message delivery.

```yaml
version: 2
boards:
  - board: example
    tenant: example
    activity_tools: true
    h1_recipients: []
```

Use matching board and tenant values across profiles and cards. List allowed
recipient profiles in `h1_recipients`. Use real profiles, not personas. A null
tenant is only valid for stale checks with activity tools off and no recipients.

### Verify delivery before rollout

Back up the configuration before making approved live changes. For each
orchestrator and recipient, configure `self_delivery.origin` with a dedicated,
non-shared DM that already has a human message. Enable `allow_gateway_injection`
only with approval. Check the adapter connection and hook registration.

On a test board, confirm that one stale reminder reaches the orchestrator,
that only the intended recipient gets the handoff reminder and that an ACK
stops further reminders. Verify that card status stays unchanged. A missing
or altered receipt means delivery is unknown, not permission to resend.

## Technical reference

<details>
<summary>Scan behavior, validation rules and delivery errors</summary>

The offline scan uses the same card, notification and handoff checks with
synthetic data. It does not establish live delivery.

- **Source-less & multi-board parity**: Evaluates running manual cards across approved `(board_identity, tenant)` scopes (`ApprovedBoardScope`) regardless of origin (`source=None`, `slack`, `a2a`, `cli`, or preexisting cards discovered across restarts), with no dependency on start-session memory. Unapproved boards, archived boards, holds, approvals, scheduled cards, unsatisfied parent dependencies, and ambiguous duplicate snapshots are skipped or rejected fail-closed. Claim TTL expiry alone does not trigger or block prompts.
- **Exact stale threshold, progress, and checked heartbeat**: Enforces the exact 900s stale threshold (`899s` silent, `900s` eligible). Novel registered owner progress (`kanban_progress`) and explicit current-owner/current-run `[manual-progress run=<id>] <payload>` board comment markers postpone the quiet clock and rearm a new episode after 900s. Natural language interpretation belongs solely to the calling agent/LLM; the plugin never infers progress, intent, ACK, or status from prose and treats board progress payloads as opaque (deduplicating whole non-blank safe payloads after Unicode NFKC, casefold, and whitespace collapse; allowing CR, LF, and TAB while rejecting other non-printable characters and nested `[manual-*` protocol control markers). Ordinary comments, duplicate/replayed progress (including across storage reopen), and checked manual heartbeats (`kanban_manual_heartbeat`) never postpone stale prompts, never rearm episodes, never renew claim TTL, and never imply ACK.
- **Durable deduplication, revalidation, and retry backoff**: Uses SQLite `episode_ledger` scanner leases and shard fencing, persistent episode deduplication across coordinator shutdown/reopen, mandatory pre-delivery card revalidation (aborting without sending on reassignment, release, run change, late hold, or late progress), proven transient non-send retries on `1`, `2`, `4` scan intervals before latching, and fail-closed `unknown` handling on unproven non-send or malformed/mismatched receipts (never blind replay).
- **Pending H1 handoff reminders**: Scans pending H1 handoffs on the same unified scan pass independently of heartbeats and owner progress, routes reminders to the verified recipient up to the attempt cap (`3`), never treats delivery as ACK, and silences future reminders across storage reopen once explicit `kanban_ack` is recorded.
- **Cadence, verified routes, safe prompts, and clean shutdown**: Runs on an absolute 600s scan cadence with no catch-up bursts and non-overlapping execution (`scan_in_progress`), fails closed on missing/unverified/mismatched assignee or recipient routes, emits bounded safe prompts containing only validated identifiers and non-escalation instructions, and quiesces/reconciles active scanner leases cleanly on `shutdown()`.
- **Offline receipt honesty**: Offline/synthetic bindings never claim a live transport receipt (`live_receipt=false`, `live_receipt_claimed=false`).

### Tool validation and unavailable routes

- **Tool handlers & `scan_once()`**: `kanban_handoff`, `kanban_ack`, `kanban_progress`, `kanban_manual_heartbeat`, and `H1Coordinator.scan_once()` fail closed with `code="unqualified_binding"` when invoked through host `register(ctx)` without a valid host policy and qualified owner scope. No live binding, synthetic fallback, or background loop is fabricated.
- **Owner progress (`kanban_progress`)**: Requires strict named `board` (not `default`), `task_id`, positive integer `run_id`, and `evidence` (string or bounded mapping validated by `handoff`); rejects unknown fields and supplied identity/inspection fields; restricts writes to the current non-persona task owner with `task:progress` matching bound runtime scope and current run. Deduplicates replayed evidence across storage reopen, never ACKs or suppresses pending H1 reminders, never mutates lifecycle, and implies no free-text D2 eligibility.
- **Checked manual liveness (`kanban_manual_heartbeat`)**: Requires strict named `board` (not `default`), `task_id`, positive integer `run_id`, and `note`; restricts writes to the current non-persona task owner with `task:heartbeat` matching bound runtime scope and current run; rejects unknown fields and supplied identity/inspection fields. Requires an independent prior service-issued inspection supplied through the trusted runtime inspection binding (never auto-created inside the handler, never inferred from `note`, never fabricated) and fails closed if missing, forged, or stale. Never renews claim TTL, never ACKs or suppresses pending H1 reminders, never advances `progress_seq` / `last_progress_at`, and never mutates task lifecycle.
- **Unavailable notification routes**: Persistence, ACK state, and notification state are reported separately. Absent a verified route resolver and delivery sink, notification delivery reports `route_status="unavailable"`, `delivery_status="unavailable"`, `delivered=false`, and `transient=false`. Through registered host `kanban_handoff` (without granting `handoff:reminder_scan` to the sender), the admission transaction (separate from the preceding comment persistence transaction) commits a new immediate attempt `#1` directly as `failed`/`route_unavailable` with `resolved_at=admitted_at` and truthful unavailable/not-delivered/recorded notification fields (no second recording call); late manual `record_attempt_result` settlement returns `already_resolved` (`applied=false`) leaving `failed` unchanged, and idempotent replay makes no mutation. Ordinary `OfflineHandoffService.create_handoff` (outside the registered host tool runtime) still admits immediate `#1` as `in_flight` and requires explicit `record_attempt_result` settlement (preserving `no_authority` enforcement when `handoff:reminder_scan` is absent).

</details>

<details>
<summary>Host prerequisites and corresponding automated tests</summary>

### Host Adapter Prerequisites

Plugin-only host adapters (`host_store.py`, `host_board.py`, `host_policy.py`, `host_delivery.py`, `host_driver.py`, wired from `__init__.py`) implement prerequisites 1–9 below and have been verified against an isolated Hermes Agent host pinned to commit `064c0c9df2d1df27a813b5978bcd11fd757dcb2d`. Absent valid per-profile policy or owner scope, host mode stays fail-closed at runtime (`unqualified_binding` or skipped ticks with visible reason codes). Operational activation and trial gates listed below (such as host commit pin/requalification, live `umask`/SQLite/dispatcher checks, `register_hook` availability, and the live non-shared DM framing trial) are operational prerequisites rather than automatic runtime refusals; live activation and configuration edits remain separately gated. Per-board tick outcomes are returned in the driver result, whereas `scan-status.json` is written to disk only for held boards.

1. **Persistent per-board SQLite storage bindings (`host_store.py`, `handoff.py`)**: Stores plugin state under `<kanban_home>/kanban/boards/<slug>/hermes-kanban-manual/` (`ledger.db`, `activity.db`, `receiver.db`, `runner.lock`, `runner.json`, `init.lock`, `scan-status.json`), never modifying `kanban.db`, `board.json`, or core files and never calling `kanban_db_connect.connect`, `plugin_data_dir`, `plugin_db`, or `apply_wal_with_fallback`. Enforces `DELETE` journal mode (refusing `-wal`/`-shm` sidecars and WAL-mode DBs without downgrading), `synchronous=FULL` (`2`), `busy_timeout=5000`, `foreign_keys=ON` (`1`), schema v1 checks without self-healing, thread-safe `SQLiteHandoffStore` (`check_same_thread=False` + `RLock`), and `HERMES_KANBAN_HOME`/`HERMES_KANBAN_DB`/`HERMES_KANBAN_BOARD` unset with `kanban_home() == get_default_hermes_root()`. Uses one `os.fchmod(lfd, 0o700)` call (sole chmod-family call in plugin code, only when `st_uid == geteuid()`), creates leaf files `O_EXCL` `0o600` (subject to `umask`), verifies TOCTOU `(st_dev, st_ino)`, and tracks archive/tombstone/re-create/hard-delete state.
   - **Operational caveats (permissions, archive, retention)**: The gateway process `umask` must preserve owner read/write (for example `0o022` or `0o077`). Under an owner-stripping `umask` such as `0o277`, a fresh `runner.lock` fails closed with `storage_permissions` (leaving a `0o400` file that keeps acquire failing until the `umask` is fixed and that file is removed while the gateway is stopped), whereas a pre-existing `runner.lock` lets acquire proceed and writes an owner-only `runner.json` (created `0o600`, subject to `umask`); both owner-stripping cases are outside supported configuration. On archive (`kanban_db_boards`), the board directory is moved away and a new tombstone receives its own 1-second timestamp; a re-created board then inherits that archive tombstone second as its `board.json` `created_at`. Because `created_at` has 1-second resolution, same-second lifecycle operations leave `created_at` ambiguous by itself; the `(st_dev, st_ino)` check only detects replacement on an already-open `BoardStore` (it is not persisted in `kmw_board_meta` across restarts or fresh opens) and cannot detect replacement if the filesystem reuses the same `(st_dev, st_ino)`. In `receiver.db`, `seen_checks.expires_at` (900 s) is recorded on insert but expired rows are never read or pruned (stricter than TTL-only single use, growing monotonically unless maintained offline). Per-board in-memory delivery diagnostics (`_board_deliveries`) drain intact to `scan-status.json` while a board is held, and for unheld boards are capped at `256` entries (`MAX_BOARD_DELIVERY_RECORDS`), dropping oldest entries and logging the dropped count.
   - **Satisfied (isolated)**: `tests/host/test_host_store.py::test_board_leaf_0700_files_0600_under_umask_0002`, `tests/host/test_host_store.py::test_wal_and_shm_sidecars_and_wal_mode_db_refused_without_switching`, `tests/host/test_host_store.py::test_sqlite_pragmas_readbacks_and_diagnostics`, `tests/host/test_host_store.py::test_archive_tombstone_recreate_hard_delete_and_identity_checks`, `tests/host/test_host_store.py::test_tick_board_json_created_at_change_raises_board_archived_or_replaced`, `tests/host/test_host_store.py::test_schema_bootstrap_and_mismatch_refusals_never_self_heal`, `tests/host/test_host_store.py::test_storage_env_override_and_default_root_refusals`, `tests/host/test_host_store.py::test_sqlite_handoff_store_thread_safe`, `tests/host/test_host_board.py::test_hsc_n1_single_chmod_family_call_in_plugin_modules`, `tests/host/test_host_board.py::test_hsc_n1_umask_0277_runner_lock_fails_closed_zero_fd_leak`, `tests/host/test_host_local_receipt.py::test_s6b_e_board_deliveries_cap_drops_oldest_and_logs_count`, `tests/host/test_host_local_receipt.py::test_s6br_n3_genuine_held_board_preserves_cap_plus_k_and_caps_after_release`.
   - **Activation / trial gate**: Record live SQLite version (`scan-status.json`); confirm gateway process `umask` preserves owner read/write; confirm `HERMES_KANBAN_HOME`, `HERMES_KANBAN_DB`, and `HERMES_KANBAN_BOARD` are unset and `kanban_home()` resolves to the default root; establish offline retention handling if `receiver.db` grows long-term.

2. **Read-only board snapshot provider, pre-delivery revalidator, and two-part watchdog dispatcher guard (`host_board.py`)**: Reads approved `(board_identity, tenant)` scopes (`ApprovedBoardScope`) strictly read-only (`read_only_db_uri`, `PRAGMA query_only=1` with readback, lossy UTF-8 `text_factory`, single `BEGIN DEFERRED ... ROLLBACK` with before/after inode checks -> `board_replaced`) and revalidates individual cards immediately before delivery using the same code. The watchdog never opens, creates, locks, or probes native `.dispatcher.lock` or `<kanban.db>.dispatch.lock`; instead it enforces a two-part guard plus backstop: **(a)** process environment pins `HERMES_KANBAN_TASK`, `HERMES_KANBAN_DB`, `HERMES_KANBAN_HOME`, and `HERMES_KANBAN_BOARD` must be unset, and **(b)** owner merged `load_config_readonly()["kanban"]` must have strict boolean `dispatch_in_gateway is False` and `reconcile_orphans is False` (absent keys, truthy non-booleans, and falsy non-booleans such as `0`/`""`/`null` all fail closed; `HERMES_KANBAN_DISPATCH_IN_GATEWAY` env override is ignored conservatively). Pre-delivery revalidation enforces the `worker_pid` and native `claim_lock` backstop; per-board election uses plugin-owned `<leaf>/runner.lock` and `<leaf>/runner.json`; the native assignee gate (`_profile_exists_fn`) is constructed only after the dispatcher guard passes.
   - **WAL read-only caveat**: `kanban.db` remains byte-identical across read-only snapshots. The first read-only snapshot of a cleanly closed WAL-mode board database may materialize an empty `0`-byte `-wal` and a `-shm` sidecar (standard SQLite read-only WAL behavior; `immutable=1` is not used because active writers exist); subsequent reads keep `kanban.db`, `-wal`, and `board.json` byte-stable.
   - **Satisfied (isolated)**: `tests/host/test_host_board.py::test_snapshot_is_read_only_and_byte_stable`, `tests/host/test_host_board.py::test_snapshot_lossy_text_factory_and_board_replaced_inode_check`, `tests/host/test_host_board.py::test_revalidator_same_code_and_worker_pid_claim_backstop`, `tests/host/test_host_board.py::test_dispatcher_guard_two_parts_and_f1_truthiness`, `tests/host/test_host_board.py::test_dispatcher_guard_exact_reason_labels_and_single_source`, `tests/host/test_host_board.py::test_guard_never_touches_native_dispatch_locks`, `tests/host/test_host_board.py::test_runner_lock_contention_and_atomic_runner_json_compatible_with_host_store`, `tests/host/test_host_board.py::test_assignee_gate_reuses_native_gate_fail_closed`, `tests/host/test_host_driver.py::test_assignee_gate_built_only_after_dispatcher_guard_passes`.
   - **Activation / trial gate**: Run the read-only merged-config activation check (`load_config()`, `get("dispatch_in_gateway", True)` truthiness, ignoring `HERMES_KANBAN_DISPATCH_IN_GATEWAY`) against the gateway process home, the default root if different, and every orchestrator and served H1-recipient home (all must yield disabled); confirm which home the native dispatcher watcher reads at boot under multiplex; confirm gateway env does not pin `HERMES_KANBAN_TASK`, `HERMES_KANBAN_DB`, `HERMES_KANBAN_HOME`, or `HERMES_KANBAN_BOARD`; confirm no standalone external dispatcher (`hermes kanban daemon`) is running.

3. **Trusted principal, multiplex scope, policy, and grant authority binding (`host_policy.py`, `host_driver.py`, `__init__.py`)**: Captures `owner` at `register(ctx)` under the owner home's scope (never calling `current_profile_name` or reading `HERMES_PROFILE*` env pins; rejecting `custom`) and enforces `scope_ok()` checks 1–5: owner matches `ctx.sdk_profiles()[1]` (`PluginHomeMoved` -> `scope_owner_unresolved`), ambient `ctx.profile_name == owner` (`scope_ambient_mismatch`), `served_profiles` in the process home's `gateway_state.json` contains `owner` (`scope_owner_not_served`; deferred at register even when a stale record is present and enforced per tick), `plugins.isolation == "in_process"` with `HERMES_PLUGIN_HOST_PROCESS != "1"` (`scope_isolation_host`), and matching `HERMES_SESSION_PROFILE` when set (`scope_profile_mismatch`). Reads version-2 `settings.policy` per profile via `ctx.get_config("policy")` only while ambient == owner, keeping `unqualified_binding` when absent, invalid, or containing any retired key (`scanner`, `scanner_peer`, `routes`, `assignees`, `runner`, `trusted_peers`, `orchestrator`, `orchestrator_profile`, or any key containing `a2a` -> `policy_retired_key`, refusing the entire policy). Production `register(ctx)` binds `kanban_handoff`, `kanban_ack`, `kanban_progress`, and `kanban_manual_heartbeat` with scoped grants (`assignee == owner` -> `{handoff:send, task:progress, task:heartbeat}`; `owner` in `h1_recipients` -> `{handoff:ack}`).
   - **Topology & recipient caveats**: Host mode runs **only** under a single multiplex gateway (`gateway.multiplex_profiles: true`). A non-multiplex gateway publishes `served_profiles: []`, so every tick and delivery pre-check fails closed with `scope_owner_not_served`. Policy `h1_recipients` must name non-persona profile IDs and must not collide with any unprefixed persona ID registered on a card.
   - **Satisfied (isolated)**: `tests/host/test_host_policy.py::test_principal_from_profile_home_not_env_pin`, `tests/host/test_host_policy.py::test_policy_absent_keeps_unqualified_binding`, `tests/host/test_host_policy.py::test_scope_requires_owner_served_and_ambient_owner`, `tests/host/test_host_policy.py::test_host_policy_compat_detectors_and_static_hygiene`, `tests/host/test_host_driver.py::test_e_s6_3_register_defers_served_check_with_present_stale_record`, `tests/host/test_host_driver.py::test_s6b_a_production_register_tool_binding_and_negative_controls`, `tests/host/test_host_driver.py::test_s6b_c_cross_board_isolation_via_register`, `tests/host/test_host_local_receipt.py::test_prechecks_all_refuse_proven_non_send_zero_inject_calls`.
   - **Activation / trial gate**: Confirm read-only that `gateway.multiplex_profiles: true` is enabled and `served_profiles` in the process home's `gateway_state.json` contains every orchestrator and served H1-recipient profile; enable the plugin with `plugins.isolation: in_process` and `HERMES_PLUGIN_HOST_PROCESS` unset on each participating profile; apply separately approved `config.yaml` edits (with rollback snapshots) supplying version-2 `settings.policy` with no retired keys and consistent `(board, tenant)` pairs; review `kanban.dispatch_profiles` (including any managed overlay) on every orchestrator and H1-recipient home.

4. **Trusted prior-inspection binding for `kanban_manual_heartbeat` (`host_delivery.py`, `host_driver.py`, `watchdog.py`, `__init__.py`)**: When the local `pre_llm_call` guard arms a verified in-process stale check, `HostDelivery` mints a service-issued `SyntheticInspection` **only when the card's `assignee == owner`**, keyed by `(owner, HERMES_SESSION_ID, board, tenant, task, run)` with a single-use 900 s TTL. Production `register(ctx)` wires the registered `kanban_manual_heartbeat` handler to the instance's single `HostDelivery` via `scoped_inspection_resolver`; non-driver instances (lacking `self_delivery`) keep `kanban_manual_heartbeat` failing closed with `unqualified_binding`. Wrong board, wrong session, second call, expired (>900 s), or `assignee != owner` are each refused; heartbeat never advances progress, ACKs handoffs, or renews claim TTL.
   - **Satisfied (isolated)**: `tests/host/test_host_local_receipt.py::test_s6b_b_e2e_heartbeat_via_registered_handler_and_cross_board_slot_isolation`, `tests/host/test_host_driver.py::test_s6b_offline_h1_runtime_scoped_service_and_inspection_seam`, `tests/host/test_host_driver.py::test_s6b_a_production_register_tool_binding_and_negative_controls`.
   - **Activation / trial gate**: Requires `self_delivery` and `PluginContext.register_hook` support on any profile that acts as both board orchestrator and card assignee; non-orchestrator assignees do not receive guard-minted inspection slots.

5. **Board-orchestrator resolver and in-process delivery sink with `post_llm_call` receipt (`host_policy.py`, `host_delivery.py`, `host_driver.py`)**:
   - **Board-orchestrator resolver**: Reads the default profile's merged config per tick and at revalidation via published `load_root_config()` (no plugin reload). Base = `kanban.orchestrator_profile`; optional per-board override = `plugins.entries.hermes-kanban-manual.settings.boards.<slug>.orchestrator_profile` in `default`'s config only (valid override wins over base; `default` is a valid profile value; non-default homes' `kanban.orchestrator_profile` and `settings.boards`, card assignee, `project_profile`, and ambient/active profile are never read). Override validation uses hybrid fail-closed blast radius: absent `settings`/`boards` (or empty `settings: {}`) resolves normally via base, whereas explicit present `null` (`settings: null` or `boards: null`, preserved by both `read_user_config_raw` and `load_root_config`), non-mapping `settings`/`boards`, or unknown/invalid/`default`/hard-deleted board slugs void the entire override section (`orchestrator_override_invalid` with the offending key in `detail`/`orchestrator_detail`), refusing all boards with zero stale sends; a bad profile or malformed entry under an existing board slug refuses only that board (never falling back to base). Driver per-board refusal outcomes (`reason`, `orchestrator_detail`) are returned in the tick result and are not written to `scan-status.json` (`scan-status.json` is written to disk only for held boards); independent recipient H1 scanning (`scan_h1_once`) continues unaffected on unheld recipient boards when orchestrator resolution fails or base is unset. Read errors (`FailedConfigRead` with `read_error` on fresh or cached reads, `RootConfigUnavailable`, `ConfigBackendUnavailable(SystemExit)`, or other exceptions) return `orchestrator_source_unreadable` (never routing on last-known-good); unset base returns `orchestrator_base_unset`; unserved orchestrator returns `orchestrator_not_served`.
   - **In-process delivery, recipient-own H1 instance, and `post_llm_call` receipt**: Stale checks target the board's resolved orchestrator (`owner` after revalidation; `orchestrator_changed` -> proven non-send, zero inject calls) via `ctx.inject_message(payload, origin=self_delivery.origin)` with one-line v2 payload `KMW-CHECK/2 kind=stale ... orch=<profile> src=<base|override>`. H1 reminders target the handoff recipient and are scanned and delivered by **the recipient's own plugin instance** through its own `self_delivery.origin` (`KMW-CHECK/2 kind=h1 ...`); registered `kanban_handoff` commits immediate attempt `#1` directly as `failed`/`route_unavailable` (`resolved_at=admitted_at`) in its admission transaction so due recipient scans at >=900 s admit and deliver `#2` without manual settlement (separate from seeded exact-frame tests that use ordinary `OfflineHandoffService` plus explicit manual settlement). Unserved recipients produce zero new reminder attempts (distinct from prior attempt history) and zero inject calls (`h1_recipient_not_served` diagnostic), with no orchestrator escalation and no A2A path. Pre-checks run in order (`instance_stopped` -> `scope_ok()` -> `self_delivery_*` -> `gateway_injection_not_consented` -> `gateway_injection_unavailable` -> revalidation), all proven non-send with zero inject calls. The local `pre_llm_call` guard verifies exact-line match, fresh read-only board+activity `loc`, and single-use `<leaf>/receiver.db` insert; `post_llm_call` accepts (`live_receipt=True`) only on a single exact `KMW-RECEIPT/2 <64hex>` reply line. Missing, duplicated, altered, interrupted, provider-error, dropped-after-`True`, or 240 s timeout outcomes record `unknown` with no replay; `inject_message` returning `False` (including the boot window before injector publication) is a proven `transient_non_send` and never disables the board ledger. All v2 lines preserve `redact_for_egress(x) == x`. Sanitized `deliveries` records (with `target`, `source` on `stale_card` records only, `handoff_id`/`attempt_number` while omitting `source` on `h1_reminder` records, and no nonce/`loc`/receipt) are written to `scan-status.json` only for held boards, while `watchdog.py` card reports retain `recipient_id` as the card assignee (stale) or handoff recipient (H1).
   - **Host hook & framing caveats**: Confirming `PluginContext.register_hook` support and running the live non-shared DM framing trial are operational activation/trial prerequisites rather than automatic runtime refusals: if the host `PluginContext` lacks `register_hook`, `pre_llm_call`/`post_llm_call` hooks are not registered (warning logged) and injected checks degrade to `unknown` (`local_receipt_timeout`). Exact-line `pre_llm_call` user-message framing is proven only at the `AIAgent.run_conversation` layer; live platform adapter framing requires a **non-shared DM** `self_delivery.origin` and remains an unexecuted live trial check.
   - **Satisfied (isolated)**: `tests/host/test_host_policy.py::test_resolver_base_override_precedence_fails_closed`, `tests/host/test_host_orchestrator_source.py::test_root_config_source_per_tick_without_reload`, `tests/host/test_host_orchestrator_source.py::test_root_config_read_failure_fails_closed`, `tests/host/test_host_orchestrator_source.py::test_root_source_ignores_ambient_and_nonroot_entries`, `tests/host/test_host_orchestrator_source.py::test_orchestrator_source_compat_detectors_and_ast_hygiene`, `tests/host/test_host_orchestrator_source.py::test_s7_p1_controls_absent_valid_and_non_null_non_mapping`, `tests/host/test_host_orchestrator_source.py::test_s7_p1_settings_null_preserves_input_and_refuses_whole_section`, `tests/host/test_host_orchestrator_source.py::test_s7_p1_boards_null_preserves_input_and_refuses_whole_section`, `tests/host/test_host_driver.py::test_e4a3_recipient_board_with_unset_base_still_delivers_h1`, `tests/test_host_delivery_codec_offline.py::test_stale_and_h1_canonical_loc_and_receipt_are_target_bound`, `tests/test_host_delivery_codec_offline.py::test_one_line_payload_format_and_strict_exact_line_parse`, `tests/test_host_delivery_codec_offline.py::test_receipt_line_verification_accepts_only_single_exact_match`, `tests/test_host_delivery_codec_offline.py::test_redaction_identity_for_payloads_and_receipt_lines`, `tests/host/test_host_local_receipt.py::test_stale_card_one_verified_check_to_orchestrator_via_inject`, `tests/host/test_host_local_receipt.py::test_stale_payload_records_orchestrator_and_source`, `tests/host/test_host_local_receipt.py::test_inject_false_is_transient_proven_non_send`, `tests/host/test_host_local_receipt.py::test_boot_window_inject_unavailable_is_transient_and_ledger_stays_enabled`, `tests/host/test_host_local_receipt.py::test_inject_exception_is_unknown_no_replay`, `tests/host/test_host_local_receipt.py::test_self_receipt_requires_reply_line`, `tests/host/test_host_local_receipt.py::test_orchestrator_changed_at_revalidation_is_proven_non_send`, `tests/host/test_host_local_receipt.py::test_h1_reminder_delivered_by_recipient_instance`, `tests/host/test_host_local_receipt.py::test_h1_recipient_not_served_zero_attempts_zero_inject_calls`, `tests/host/test_host_local_receipt.py::test_cross_instance_isolation`, `tests/host/test_host_local_receipt.py::test_unmapped_or_not_served_orchestrator_zero_inject_calls`, `tests/host/test_host_local_receipt.py::test_e_s6_2_stop_precheck_h1_and_stale`, `tests/host/test_host_local_receipt.py::test_host_delivery_compat_and_static_hygiene`, `tests/host/test_host_local_receipt.py::test_s7_p5_registered_unacked_handoff_due_scan_reaches_recipient`, `tests/host/test_host_local_receipt.py::test_s7_p5_controls_settled_positive_and_ack_suppression`, `tests/host/test_host_local_receipt.py::test_s7_p5_fences_genuine_in_flight_unknown_cap_and_cooldown`, `tests/host/test_host_local_receipt.py::test_s7_p5_registered_initial_receipt_state_replay_and_due_dispatch`, `tests/host/test_host_local_receipt.py::test_s7_p5_registered_late_settlement_already_resolved_and_ack_suppresses_due`.
   - **Activation / trial gate**: Confirm host `PluginContext.register_hook` exists; confirm read-only that gateway launch home equals the default root and inspect live `kanban.orchestrator_profile` (any `settings.boards.<slug>.orchestrator_profile` override requires a separately approved live edit with rollback snapshot); separately approve per-orchestrator and per-served-H1-recipient `allow_gateway_injection: true` and a **non-shared DM** `self_delivery.origin` (with an existing committed human message and connected adapter; check payloads and `KMW-RECEIPT/2` replies appear visibly in that chat); execute the live non-shared DM framing trial to confirm `pre_llm_call` receives the exact payload line without adapter framing corruption.

6. **Host scan scheduler, reload/handover fencing, lease renewal, and lifecycle hookup (`host_driver.py`, `__init__.py`, `watchdog.py`)**: On valid policy with `self_delivery`, `register(ctx)` registers one platform handler factory on `self_delivery.origin.platform`, delivery hooks, and one `host_unload` callback (`register_unload=False`; package-relative imports only with the legacy bare `from watchdog` fallback removed). Non-driver profiles register tools only (logging `self_delivery_unconfigured` if listed in `h1_recipients`). The factory checks owner scope `(1)(2)(4)` at connect and spawns a single `kmw-runner` task (no duplicate spawn on reconnect). Ticks run immediately and then on an absolute 600 s monotonic cadence with no catch-up or overlap (`previous_tick_running`), skipping when disconnected, paused (`estop_engaged`), or out of scope, propagating owner contextvars into `asyncio.to_thread`, renewing ledger leases before reserve when `< 270 s` remain (`lease_lost` stops the board and defers remaining cards), isolating per-board exceptions with `error_type` and `logger.exception` (without payloads), and running `scan_h1_once` for unheld recipient boards. Drain and unload perform generation-checked quiesce (`quiesce_scanner` -> `reconcile_shard` only if quiesced, using the actual quiesce-time clock rather than a request-time pin), fence in-flight ticks (`engine_stopped`), preserve held-board delivery diagnostics until actual lock release, handle in-process reload and live root-config orchestrator handover without replay, and recover mid-send crashes as `unknown`/`scanner_crash_orphaned_sending` after lease expiry.
   - **Satisfied (isolated)**: `tests/test_host_cadence_offline.py::test_immediate_first_tick_and_600s_alignment_without_catchup`, `tests/test_host_cadence_offline.py::test_no_overlap_slow_tick_skips_and_logs`, `tests/test_host_cadence_offline.py::test_skip_on_scope_false_paused_and_disconnected_with_logged_reasons`, `tests/test_host_cadence_offline.py::test_context_propagation_into_to_thread_sees_owner_scope`, `tests/test_host_cadence_offline.py::test_cancellation_sets_fence_and_drains_once_idempotent`, `tests/test_driver_seams_offline.py::test_scan_renews_lease_below_threshold_before_reserve`, `tests/test_driver_seams_offline.py::test_scan_stops_on_lease_lost_and_defers_remaining_cards`, `tests/host/test_host_driver.py::test_connect_spawns_single_driver_and_unload_quiesces`, `tests/host/test_host_driver.py::test_register_without_self_delivery_registers_no_driver`, `tests/host/test_host_driver.py::test_factory_requires_owner_scope_at_connect`, `tests/host/test_host_driver.py::test_f1_init_no_bare_watchdog_import`, `tests/host/test_host_driver.py::test_tick_rechecks_scope_before_any_config_read`, `tests/host/test_host_driver.py::test_non_orchestrator_instance_never_opens_runner_lock`, `tests/host/test_host_driver.py::test_two_instances_one_process_single_holder`, `tests/host/test_host_driver.py::test_inprocess_reload_waits_for_drain_without_replay`, `tests/host/test_host_driver.py::test_kill_mid_send_reconciles_unknown_after_lease_expiry`, `tests/host/test_host_driver.py::test_orchestrator_change_hands_over_without_replay`, `tests/host/test_host_driver.py::test_deferred_drain_uses_actual_quiesce_time`, `tests/host/test_host_driver.py::test_unload_fences_inflight_tick_across_boards`, `tests/host/test_host_driver.py::test_engine_stop_fences_run_boards_and_open_held_board`, `tests/host/test_host_driver.py::test_board_failure_is_isolated`, `tests/host/test_host_driver.py::test_s5b3_n3_r1a_race_returns_engine_stopped_without_error_log`, `tests/host/test_host_driver.py::test_e_s6_1_item_6_wire_host_driver_wires_delivery_hooks_and_scan_status_deliveries`, `tests/host/test_host_local_receipt.py::test_s6br3_n3_deferred_unload_keeps_held_diagnostics_until_actual_release`.
   - **Activation / trial gate**: Verify on a live multiplex gateway that adapter `connect()` invokes the registered factory under each orchestrator and served H1-recipient profile's owner scope and that the origin platform adapter remains connected; complete independent isolated plugin loader/registration checks after the package-relative import cleanup.

7. **Board-to-activity `task_state` synchronization (`handoff.py`, `host_driver.py`)**: `SQLiteHandoffStore.sync_task_state(...)` atomically upserts the 8 projection columns (`board_id`, `tenant_id`, `task_id`, `current_manual_run_id`, `owner_id`, `status`, `claim_token`, `hold_reason`) and replaces non-persona `task_principals` with policy `h1_recipients` in one write transaction (`seed_task` stays unchanged for offline tests). Same-run updates preserve `progress_seq`, `last_progress_at`, `last_manual_heartbeat_at`, and `manual_heartbeat_count`; run changes reset per-run timestamps/count while keeping `progress_seq` monotonic; unchanged calls are idempotent. Invoked by the board runner (for running cards and previously projected cards that left running, preserving stored run id and emitting `task_state_card_missing` for natively deleted cards), by H1-recipient instances before `scan_h1_once` (even when the base orchestrator is unset), and by registered tool handlers on unheld boards before acting. Any collision between `h1_recipients` and a registered unprefixed persona fails closed per card (`ValidationError`) without aborting other cards or boards.
   - **Satisfied (isolated)**: `tests/test_h1_seams_offline.py::test_seed_task_unchanged`, `tests/test_h1_seams_offline.py::test_sync_task_state_inserts_then_upserts_same_run_preserving_progress`, `tests/test_h1_seams_offline.py::test_sync_task_state_run_change_resets_per_run_fields_keeps_seq_monotonic`, `tests/test_h1_seams_offline.py::test_sync_task_state_replaces_principals_atomically`, `tests/test_h1_seams_offline.py::test_sync_task_state_owner_change_yields_owner_mismatch_for_old_owner`, `tests/test_h1_seams_offline.py::test_sync_task_state_persona_conflict_leaves_tables_unchanged`, `tests/test_driver_seams_offline.py::test_list_task_states_is_read_only`, `tests/host/test_host_driver.py::test_task_state_projection_running_and_left_running`, `tests/host/test_host_driver.py::test_s6b_d_tool_handler_syncs_task_state_on_unheld_board`, `tests/host/test_host_driver.py::test_sync_task_state_persona_collision_is_per_card_refusal`, `tests/host/test_host_driver.py::test_e4a3_recipient_board_with_unset_base_still_delivers_h1`.
   - **Activation / trial gate**: Confirm participating profiles agree on `(board, tenant)` and that `h1_recipients` do not conflict with registered unprefixed persona IDs; reconcile pre-activation unmarked holds or scope monitoring to post-activation runs.

8. **Non-null `tenant` requirement for registered activity & H1 tools (`host_policy.py`, `host_driver.py`, `handoff.py`)**: Policy validation requires a non-null validated `tenant` whenever `activity_tools: true` or `h1_recipients` is non-empty (`tenant_required`); stale-only approved boards (`tenant: null`, `activity_tools: false`, `h1_recipients: []`) are permitted and rely on board comment markers (`[manual-progress ...]`, `[manual-wait ...]`) only. `resolve_principal_for` and registered tool handlers refuse null-tenant cards with `code="tenant_required"`, always reading tenant from unique board policy and rejecting tenant argument overrides.
   - **Satisfied (isolated)**: `tests/host/test_host_policy.py::test_principal_from_profile_home_not_env_pin`, `tests/host/test_host_policy.py::test_policy_absent_keeps_unqualified_binding`, `tests/host/test_host_driver.py::test_s6b_a_production_register_tool_binding_and_negative_controls`.
   - **Activation / trial gate**: Confirm every board configured with `activity_tools: true` or non-empty `h1_recipients` carries a non-null validated `tenant` matching its cards.

9. **Per-task `h1_runtimes` and recipient-filtered multi-task H1 scanning (`handoff.py`, `watchdog.py`, `host_driver.py`)**: Builds one card-scoped `OfflineH1Runtime` per approved running non-null-tenant card whose assignee passes the native `dispatch_profiles` gate in owner scope (minting `{handoff:reminder_scan}` only; failing cards record `h1_scan_unauthorized`). `OfflineHandoffService(..., reminder_recipient=owner)` filters `scan_reminders` to handoffs addressed to the calling instance's `owner` without reading or writing `sender_scan_state` (preventing cross-recipient starvation while preserving 600 s cadence, 900 s cooldown, 3-attempt cap, and `in_flight` fencing; `reminder_recipient=None` preserves default behavior). Unheld recipient boards run `H1Coordinator.scan_h1_once(...)` without ledger or `runner.lock` (even when the base orchestrator is unset). Read errors while listing prior attempts in the unresolved-unknown guard record `prior_attempt_status_unreadable` without sending (real prior `unknown` keeps `prior_attempt_unknown`). `OfflineHandoffService.list_pending_sent_handoffs(ctx)` provides a grant-checked read-only listing for `h1_recipient_not_served` diagnostics without admission. Registered `kanban_handoff` commits immediate attempt `#1` as `failed`/`route_unavailable` (`resolved_at=admitted_at`) in its admission transaction without granting `handoff:reminder_scan` to the sender, unblocking recipient due scans at >=900 s while late `record_attempt_result` settlement returns `already_resolved` (`applied=false`) and ordinary `OfflineHandoffService` retains `in_flight` plus explicit settlement (`no_authority` without `handoff:reminder_scan`). ACKed, fenced, and unserved paths commit zero new reminder attempts (preserving prior attempt history). H1 delivery records omit `source` (unlike stale-card records), and `scan-status.json` is written to disk only for held boards.
   - **Satisfied (isolated)**: `tests/test_h1_seams_offline.py::test_reminder_recipient_filter_admits_only_own_handoffs`, `tests/test_h1_seams_offline.py::test_reminder_recipient_none_is_s1_behaviour`, `tests/test_h1_seams_offline.py::test_prior_attempt_read_error_is_labelled_and_not_sent`, `tests/test_h1_seams_offline.py::test_h1_only_scan_without_ledger_or_runner_lock`, `tests/test_driver_seams_offline.py::test_list_pending_sent_handoffs_is_grant_checked_read_only`, `tests/host/test_host_driver.py::test_host_h1_runtime_resolve_principal_is_card_scoped`, `tests/host/test_host_driver.py::test_held_slug_runs_scan_once_only_and_unheld_recipient_slug_runs_scan_h1_once_only`, `tests/host/test_host_driver.py::test_e4a3_recipient_board_with_unset_base_still_delivers_h1`, `tests/host/test_host_driver.py::test_scan_status_json_written_per_held_board`, `tests/host/test_host_local_receipt.py::test_h1_reminder_delivered_by_recipient_instance`, `tests/host/test_host_local_receipt.py::test_h1_recipient_not_served_zero_attempts_zero_inject_calls`, `tests/host/test_host_local_receipt.py::test_s7_p5_registered_unacked_handoff_due_scan_reaches_recipient`, `tests/host/test_host_local_receipt.py::test_s7_p5_controls_settled_positive_and_ack_suppression`, `tests/host/test_host_local_receipt.py::test_s7_p5_fences_genuine_in_flight_unknown_cap_and_cooldown`, `tests/host/test_host_local_receipt.py::test_s7_p5_registered_initial_receipt_state_replay_and_due_dispatch`, `tests/host/test_host_local_receipt.py::test_s7_p5_registered_late_settlement_already_resolved_and_ack_suppresses_due`, `tests/test_integration_offline.py::test_08_creation_post_commit_recording_errors_already_resolved_and_no_authority`.
   - **Activation / trial gate**: Each served H1 recipient must run inside the same multiplex gateway with `allow_gateway_injection: true`, a connected adapter, and a non-shared DM `self_delivery.origin` (unserved recipients fail closed with `h1_recipient_not_served` and zero new reminder attempts).

</details>

<details>
<summary>Compatibility, test coverage and live checks</summary>

### Verification Boundaries

- **Host baseline pin & requalification gate**: Isolated host verification is pinned to Hermes Agent commit `064c0c9df2d1df27a813b5978bcd11fd757dcb2d`. At activation, live Hermes Agent `HEAD` must equal `064c0c9df2d1df27a813b5978bcd11fd757dcb2d`, or a passing isolated host-rebase requalification run (import-origin verification, full suite inventory match, and consumed-symbol compatibility check) must be completed against the newer `HEAD` first.
- **Verified against real isolated Hermes host code (`064c0c9df2d1df27a813b5978bcd11fd757dcb2d`)**: Real `hermes_cli.kanban_db`, `kanban_db_boards` (including archive/recreate behavior where recreated boards inherit the archive tombstone's 1-second `created_at`), `kanban_db_dispatch._profile_exists_fn`, `config.load_config_readonly`, `config.read_user_config_raw`, `config_effective.load_root_config`/`RootConfigUnavailable`, `profiles.normalize_profile_name`/`profile_exists`, `plugin_isolation.isolation_mode`, `gateway.status.read_runtime_status`, `gateway.session_context`, `sqlite_support.read_only_db_uri`, `agent.redact.redact_for_egress`; real per-home `PluginManager`/`PluginContext`, real `publish_gateway_message_host`, real `GatewayPluginInjectionMixin._schedule_plugin_message_injection`, and real `AIAgent.run_conversation` executing `pre_llm_call` and `post_llm_call` hooks; real registered `kanban_handoff` -> recipient due reminder flow without manual settlement (separate from seeded ordinary-service manual-settlement exact-frame tests), held-only `scan-status.json` disk writes, and H1 delivery records omitting `source` (while stale-card records carry `source`); real SQLite files, `fcntl.flock`, `os.open`/`os.fchmod`/`os.lstat`/`os.replace`, and `umask` enforcement under isolated temp roots with nonlocal socket/DNS blocking.
- **Simulated or synthetic in isolated tests**: In-process `127.0.0.1` loopback OpenAI-compatible HTTP stub replacing external LLM providers; synthetic profiles, boards, and clocks (`SyntheticClock`, `_FakeMonotonic`); test-harness gateway adapters (`_ProfileAdapter`, `_FakeAdapter`), fixture `gateway_state.json`, and stubbed `_plugin_origin_admissible` in the local-receipt harness; dead-holder crash recovery simulated by releasing the lock fd while keeping the active lease row (rather than `SIGKILL`ing a real process); and unit-test fake register contexts or stubbed `inject_message` callbacks where noted in the test modules.
- **Unexecuted live & trial gates**:
  - Live **non-shared DM** framing trial through a real platform adapter (proving exact-line `pre_llm_call` matching end-to-end beyond the `AIAgent.run_conversation` layer).
  - Live `PluginContext.register_hook` availability check on the running gateway.
  - Live `gateway.multiplex_profiles: true`, `served_profiles` boot timing, gateway launch home == default root, and live adapter `connect()` owner-scope contextvar propagation on both primary and secondary profiles.
  - Live read-only merged-config `dispatch_in_gateway: false` check across process home, default root, orchestrator homes, and served H1-recipient homes (plus confirming native dispatcher watcher boot-home resolution and absence of standalone dispatchers).
  - Live host `HEAD == 064c0c9df2d1df27a813b5978bcd11fd757dcb2d` pin check (or rebase requalification), live SQLite version and gateway `umask` check, separately approved live `config.yaml` edits with rollback snapshots, and independent isolated plugin loader/registration checks.

</details>

## Tests

Run these commands from the repository root.

### Standard library only

This suite ignores `PYTHONPATH` and needs neither Hermes nor network access.

```sh
python3 -B -E -S -m unittest -v \
  tests.test_activity_offline tests.test_driver_seams_offline \
  tests.test_h1_seams_offline tests.test_handoff_offline \
  tests.test_host_seams_offline tests.test_integration_offline \
  tests.test_scan_offline
```

### With Hermes installed

Use an isolated environment with Hermes Agent and its dependencies. See the
[CI workflow](.github/workflows/tests.yml) for the version used in CI. Check
the host compatibility notes above before deploying a different revision.

```sh
python -m unittest discover -s tests -p 'test_*.py' -v
python -m unittest discover -s tests/host -p 'test_host_*.py' -v
hermes plugins doctor . --ci
python -m hermes_cli.main plugins validate . --json
```

To run individual suites, use rooted discovery so Hermes's own `tests`
package cannot shadow this repository. Despite their names, the cadence and
delivery codec suites import Hermes and cannot run with `-S`.

```sh
python -m unittest discover -s tests -p test_host_cadence_offline.py -v
python -m unittest discover -s tests -p test_host_delivery_codec_offline.py -v
python -m unittest discover -s tests -p test_manual.py -v
```

The manual tests create a temporary board and use the current profile name. They do not require a running Gateway.
