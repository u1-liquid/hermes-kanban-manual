"""Host-adapter policy loader, scope verification, principal binding, and orchestrator resolver.

Implements host policy, scoping, principal resolution, and board orchestrator resolution without
per-profile env-pin assumptions or plugin-owned permission management:
- Scope verification (scope_ok 1-5): owner captured at register and re-verified via ctx.sdk_profiles()[1]
  (PluginHomeMoved -> scope_owner_unresolved), ambient == owner (scope_ambient_mismatch),
  served_profiles in PROCESS home's gateway_state.json (scope_owner_not_served),
  in-process host marker + isolation_mode (scope_isolation_host), and optional session profile
  (scope_profile_mismatch).
- Policy loader: reads via ctx.get_config("policy") only while ambient scope matches owner;
  validates version == 2, unique (board, tenant), non-'default' boards, non-null tenant when
  activity_tools is enabled, self_delivery.origin validation, and refuses retired keys
  (including h1_recipients); absent or invalid policy keeps unqualified_binding.
- Principal binding: principal_id = owner only while scope_ok holds, derived strictly from
  profile home (never profile env pins), rejecting 'custom', refusing null tenant with
  tenant_required, and keeping activity_tools opt-in and host access boundaries intact without
  plugin-owned ACL/grants/allowlist policy.
- BoardOrchestratorResolver: pure function over one in-memory root mapping with injected
  board_exists, profile_exists, and served_profiles, plus a builder bound to load_root_config().
  Whole-section void for unknown/invalid/'default'/deleted board slugs or non-mapping
  settings/boards sections; per-board refusal for bad profile or malformed entry under an
  existing slug (never falling back to base).
- Compat detectors for every unpublished host coupling used by host policy and orchestrator routing.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
import inspect
import os
from typing import Any

from gateway import session_context as _gateway_session_context
from gateway import status as _gateway_status
from hermes_cli import config_effective as _config_effective
from hermes_cli import kanban_db as _kanban_db
from hermes_cli import plugin_isolation as _plugin_isolation
from hermes_cli import plugins as _hermes_plugins
from hermes_cli import profiles as _hermes_profiles
from hermes_cli.config_effective import RootConfigUnavailable, load_root_config
from hermes_cli.plugin_isolation import isolation_mode
from hermes_cli.plugins import PluginHomeMoved
from hermes_cli.profiles import normalize_profile_name, profile_exists
from hermes_constants import PROFILE_ID_RE

from . import card_predicate, handoff, host_board, host_store, watchdog


PLUGIN_ID = "hermes-kanban-manual"
POLICY_VERSION = 2
POLICY_CONFIG_KEY = "policy"
HOST_PROCESS_ENV_MARKER = "HERMES_PLUGIN_HOST_PROCESS"
SESSION_PROFILE_ENV = "HERMES_SESSION_PROFILE"

SCOPE_REASONS = (
    "scope_owner_unresolved",
    "scope_ambient_mismatch",
    "scope_owner_not_served",
    "scope_isolation_host",
    "scope_profile_mismatch",
)
ORCHESTRATOR_REASONS = (
    "orchestrator_source_unreadable",
    "orchestrator_override_invalid",
    "orchestrator_base_unset",
    "orchestrator_base_invalid",
    "orchestrator_not_served",
)

_RETIRED_EXACT_KEYS = frozenset(
    {
        "scanner",
        "scanner_peer",
        "routes",
        "assignees",
        "runner",
        "trusted_peers",
        "orchestrator",
        "orchestrator_profile",
        "h1_recipients",
    }
)
_ALLOWED_POLICY_KEYS = frozenset({"version", "boards", "self_delivery"})
_ALLOWED_BOARD_POLICY_KEYS = frozenset({"board", "tenant", "activity_tools"})
_ALLOWED_SELF_DELIVERY_KEYS = frozenset({"origin"})
_ALLOWED_ORIGIN_KEYS = frozenset(
    {
        "platform",
        "chat_id",
        "profile",
        "thread_id",
        "chat_type",
        "scope_id",
        "chat_name",
        "user_id",
        "parent_chat_id",
        "source",
    }
)


@dataclass(frozen=True)
class ScopeCheckResult:
    ok: bool
    reason: str
    owner: str | None = None
    detail: str | None = None


@dataclass(frozen=True)
class SelfDeliveryConfig:
    origin: dict[str, Any]
    platform: str
    chat_id: str
    profile: str | None = None


@dataclass(frozen=True)
class BoardPolicy:
    board: str
    tenant: str | None
    activity_tools: bool


@dataclass(frozen=True)
class HostPolicy:
    version: int
    owner: str
    boards: tuple[BoardPolicy, ...]
    self_delivery: SelfDeliveryConfig | None = None

    def board_names(self) -> tuple[str, ...]:
        seen: list[str] = []
        for entry in self.boards:
            if entry.board not in seen:
                seen.append(entry.board)
        return tuple(seen)

    def approved_scopes(self) -> tuple[card_predicate.ApprovedBoardScope, ...]:
        return tuple(
            card_predicate.ApprovedBoardScope(entry.board, entry.tenant)
            for entry in self.boards
        )

    def entries_for_board(self, board: str) -> tuple[BoardPolicy, ...]:
        return tuple(entry for entry in self.boards if entry.board == board)

    def find_board_entry(self, board: str, tenant: str | None) -> BoardPolicy | None:
        for entry in self.boards:
            if entry.board == board and entry.tenant == tenant:
                return entry
        return None


@dataclass(frozen=True)
class PolicyLoadResult:
    ok: bool
    policy: HostPolicy | None
    code: str
    reason: str
    detail: str | None = None


@dataclass(frozen=True)
class PrincipalResolution:
    ok: bool
    principal: handoff.PrincipalContext | None
    code: str
    reason: str
    detail: str | None = None


@dataclass(frozen=True)
class OrchestratorResolution:
    status: str  # "mapped" | "refused"
    profile: str | None
    source: str | None  # "base" | "override" | None
    reason: str
    detail: str | None = None


def _has_control_chars(text: str) -> bool:
    return any(ord(ch) < 0x20 or 0x7F <= ord(ch) <= 0x9F for ch in text)


def _is_retired_key(key: object) -> bool:
    if type(key) is not str:
        return False
    low = key.strip().lower()
    return low in _RETIRED_EXACT_KEYS or "a2a" in low


def _validate_profile_id(raw: object) -> str | None:
    """Validate and normalize a profile identifier; rejects 'custom' and invalid names."""
    if type(raw) is not str or not raw.strip():
        return None
    try:
        canon = normalize_profile_name(raw)
    except Exception:
        return None
    if type(canon) is not str or not canon or canon == "custom":
        return None
    if canon == "default":
        return "default"
    if not PROFILE_ID_RE.match(canon):
        return None
    return canon


def _validate_board_slug(raw: object) -> str | None:
    if type(raw) is not str or raw == "default" or not host_store.BOARD_SLUG_RE.fullmatch(raw):
        return None
    return raw


def _extract_sdk_owner(ctx: Any) -> tuple[str | None, str | None]:
    """Call ctx.sdk_profiles() and return (validated_owner, error_detail)."""
    sdk_fn = getattr(ctx, "sdk_profiles", None)
    if not callable(sdk_fn):
        return (None, "sdk_profiles_missing")
    try:
        res = sdk_fn()
    except PluginHomeMoved as exc:
        return (None, f"plugin_home_moved:{exc}")
    except Exception as exc:
        return (None, f"sdk_profiles_error:{type(exc).__name__}")
    if not isinstance(res, tuple) or len(res) != 2:
        return (None, "sdk_profiles_malformed")
    _names, raw_owner = res
    owner = _validate_profile_id(raw_owner)
    if owner is None:
        return (None, f"sdk_owner_invalid:{raw_owner!r}")
    return (owner, None)


class PluginScope:
    """Per-instance owner binding captured at register(ctx) and checked via scope_ok()."""

    def __init__(
        self,
        ctx: Any,
        owner: str | None,
        *,
        capture_reason: str = "ok",
        capture_detail: str | None = None,
    ) -> None:
        self._ctx = ctx
        self._owner = owner
        self._capture_reason = capture_reason
        self._capture_detail = capture_detail

    @property
    def ctx(self) -> Any:
        return self._ctx

    @property
    def owner(self) -> str | None:
        return self._owner

    @classmethod
    def capture_at_register(cls, ctx: Any) -> PluginScope:
        """Capture owner from ctx.profile_name under the owner scope and verify with ctx.sdk_profiles()[1]."""
        try:
            raw_owner = getattr(ctx, "profile_name", None)
        except Exception as exc:
            return cls(
                ctx,
                None,
                capture_reason="scope_owner_unresolved",
                capture_detail=f"profile_name_error:{type(exc).__name__}",
            )

        owner = _validate_profile_id(raw_owner)
        if owner is None:
            return cls(
                ctx,
                None,
                capture_reason="scope_owner_unresolved",
                capture_detail=f"owner_invalid:{raw_owner!r}",
            )

        sdk_owner, sdk_err = _extract_sdk_owner(ctx)
        if sdk_err is not None or sdk_owner != owner:
            return cls(
                ctx,
                None,
                capture_reason="scope_owner_unresolved",
                capture_detail=sdk_err or f"sdk_owner_mismatch:{sdk_owner!r}!={owner!r}",
            )
        return cls(ctx, owner)

    def scope_ok(
        self,
        *,
        at_register: bool = False,
        check_session: bool = True,
        read_status: Callable[[], Any] | None = None,
        get_session: Callable[[str, str], str] | None = None,
        get_isolation_mode: Callable[[], str] | None = None,
    ) -> ScopeCheckResult:
        """Evaluate scope_ok() checks 1-5 in order."""
        # 1. Owner resolved and matches ctx.sdk_profiles()[1] (PluginHomeMoved -> scope_owner_unresolved).
        owner = _validate_profile_id(self._owner)
        if owner is None:
            return ScopeCheckResult(
                ok=False,
                reason="scope_owner_unresolved",
                owner=None,
                detail=self._capture_detail or "owner_not_captured",
            )
        sdk_owner, sdk_err = _extract_sdk_owner(self._ctx)
        if sdk_err is not None or sdk_owner != owner:
            return ScopeCheckResult(
                ok=False,
                reason="scope_owner_unresolved",
                owner=owner,
                detail=sdk_err or f"sdk_owner_mismatch:{sdk_owner!r}!={owner!r}",
            )

        # 2. Ambient == owner (required before any ambient config read such as isolation_mode or ctx.get_config).
        try:
            raw_ambient = getattr(self._ctx, "profile_name", None)
        except Exception as exc:
            return ScopeCheckResult(
                ok=False,
                reason="scope_ambient_mismatch",
                owner=owner,
                detail=f"ambient_error:{type(exc).__name__}",
            )
        ambient = _validate_profile_id(raw_ambient)
        if ambient != owner:
            return ScopeCheckResult(
                ok=False,
                reason="scope_ambient_mismatch",
                owner=owner,
                detail=f"ambient={raw_ambient!r}!=owner={owner!r}",
            )

        # 3. Served: when ctx.process_role() == "gateway", process home's gateway_state.json served_profiles contains owner.
        role_fn = getattr(self._ctx, "process_role", None)
        if not callable(role_fn):
            return ScopeCheckResult(
                ok=False,
                reason="scope_owner_not_served",
                owner=owner,
                detail="process_role_missing",
            )
        try:
            role = role_fn()
        except Exception as exc:
            return ScopeCheckResult(
                ok=False,
                reason="scope_owner_not_served",
                owner=owner,
                detail=f"process_role_error:{type(exc).__name__}",
            )

        if role == "gateway":
            status_reader = _gateway_status.read_runtime_status if read_status is None else read_status
            try:
                status = status_reader()
            except Exception as exc:
                return ScopeCheckResult(
                    ok=False,
                    reason="scope_owner_not_served",
                    owner=owner,
                    detail=f"runtime_status_error:{type(exc).__name__}",
                )
            if status is None:
                if not at_register:
                    return ScopeCheckResult(
                        ok=False,
                        reason="scope_owner_not_served",
                        owner=owner,
                        detail="runtime_status_missing",
                    )
            else:
                if not isinstance(status, Mapping):
                    return ScopeCheckResult(
                        ok=False,
                        reason="scope_owner_not_served",
                        owner=owner,
                        detail="runtime_status_malformed",
                    )
                raw_served = status.get("served_profiles")
                if not isinstance(raw_served, (list, tuple)):
                    return ScopeCheckResult(
                        ok=False,
                        reason="scope_owner_not_served",
                        owner=owner,
                        detail="served_profiles_invalid",
                    )
                served_set: set[str] = set()
                for item in raw_served:
                    norm = _validate_profile_id(item)
                    if norm is not None:
                        served_set.add(norm)
                if owner not in served_set:
                    return ScopeCheckResult(
                        ok=False,
                        reason="scope_owner_not_served",
                        owner=owner,
                        detail=f"owner_not_in_served_profiles:{owner}",
                    )

        # 4. In-process: HERMES_PLUGIN_HOST_PROCESS != "1" AND isolation_mode() == "in_process".
        if os.environ.get(HOST_PROCESS_ENV_MARKER) == "1":
            return ScopeCheckResult(
                ok=False,
                reason="scope_isolation_host",
                owner=owner,
                detail="host_process_marker_set",
            )
        iso_fn = isolation_mode if get_isolation_mode is None else get_isolation_mode
        try:
            iso = iso_fn()
        except Exception as exc:
            return ScopeCheckResult(
                ok=False,
                reason="scope_isolation_host",
                owner=owner,
                detail=f"isolation_mode_error:{type(exc).__name__}",
            )
        if iso != "in_process":
            return ScopeCheckResult(
                ok=False,
                reason="scope_isolation_host",
                owner=owner,
                detail=f"isolation_mode={iso!r}",
            )

        # 5. Session: if HERMES_SESSION_PROFILE is non-empty, it must equal owner.
        if check_session:
            session_reader = (
                _gateway_session_context.get_session_env
                if get_session is None
                else get_session
            )
            try:
                raw_sp = session_reader(SESSION_PROFILE_ENV, "")
            except Exception as exc:
                return ScopeCheckResult(
                    ok=False,
                    reason="scope_profile_mismatch",
                    owner=owner,
                    detail=f"session_env_error:{type(exc).__name__}",
                )
            if type(raw_sp) is str and raw_sp.strip():
                session_prof = _validate_profile_id(raw_sp)
                if session_prof != owner:
                    return ScopeCheckResult(
                        ok=False,
                        reason="scope_profile_mismatch",
                        owner=owner,
                        detail=f"session_profile={raw_sp!r}!=owner={owner!r}",
                    )
            elif raw_sp is not None and type(raw_sp) is not str:
                return ScopeCheckResult(
                    ok=False,
                    reason="scope_profile_mismatch",
                    owner=owner,
                    detail=f"session_profile_type={type(raw_sp).__name__}",
                )

        return ScopeCheckResult(ok=True, reason="ok", owner=owner)


def scope_ok(scope: PluginScope, **kwargs: Any) -> ScopeCheckResult:
    """Convenience wrapper evaluating PluginScope.scope_ok()."""
    if not isinstance(scope, PluginScope):
        return ScopeCheckResult(
            ok=False,
            reason="scope_owner_unresolved",
            owner=None,
            detail="scope_not_plugin_scope",
        )
    return scope.scope_ok(**kwargs)


def _invalid_policy(reason: str, detail: str | None = None) -> PolicyLoadResult:
    return PolicyLoadResult(
        ok=False,
        policy=None,
        code="unqualified_binding",
        reason=reason,
        detail=detail,
    )


def _validate_self_delivery(raw: Any, *, owner: str) -> tuple[SelfDeliveryConfig | None, str | None, str | None]:
    if raw is None:
        return (None, None, None)
    if not isinstance(raw, Mapping):
        return (None, "self_delivery_origin_invalid", "self_delivery_not_mapping")
    for key in raw:
        if _is_retired_key(key):
            return (None, "policy_retired_key", f"retired_key:self_delivery.{key}")
        if key not in _ALLOWED_SELF_DELIVERY_KEYS:
            return (None, "self_delivery_origin_invalid", f"unexpected_key:self_delivery.{key}")
    if "origin" not in raw:
        return (None, "self_delivery_origin_invalid", "missing_origin")

    origin_raw = raw["origin"]
    if not isinstance(origin_raw, Mapping):
        return (None, "self_delivery_origin_invalid", "origin_not_mapping")

    clean_origin: dict[str, Any] = {}
    for key, val in origin_raw.items():
        if _is_retired_key(key):
            return (None, "policy_retired_key", f"retired_key:self_delivery.origin.{key}")
        if type(key) is not str or key not in _ALLOWED_ORIGIN_KEYS:
            return (None, "self_delivery_origin_invalid", f"unexpected_key:origin.{key!r}")
        clean_origin[key] = val

    platform = clean_origin.get("platform")
    if type(platform) is not str or not platform.strip() or _has_control_chars(platform):
        return (None, "self_delivery_origin_invalid", "origin_platform_invalid")
    chat_id = clean_origin.get("chat_id")
    if type(chat_id) is not str or not chat_id.strip() or _has_control_chars(chat_id):
        return (None, "self_delivery_origin_invalid", "origin_chat_id_invalid")

    origin_profile: str | None = None
    if "profile" in clean_origin:
        raw_prof = clean_origin["profile"]
        norm_prof = _validate_profile_id(raw_prof)
        if norm_prof is None:
            return (None, "self_delivery_origin_invalid", f"origin_profile_invalid:{raw_prof!r}")
        if norm_prof != owner:
            return (
                None,
                "self_delivery_origin_foreign",
                f"origin_profile={norm_prof}!={owner}",
            )
        origin_profile = norm_prof
        clean_origin["profile"] = norm_prof

    clean_origin["platform"] = platform.strip()
    clean_origin["chat_id"] = chat_id.strip()
    return (
        SelfDeliveryConfig(
            origin=clean_origin,
            platform=clean_origin["platform"],
            chat_id=clean_origin["chat_id"],
            profile=origin_profile,
        ),
        None,
        None,
    )


def validate_policy(raw: Any, *, owner: str) -> PolicyLoadResult:
    """Validate raw policy mapping for the given canonical owner profile."""
    clean_owner = _validate_profile_id(owner)
    if clean_owner is None:
        return _invalid_policy("scope_owner_unresolved", f"invalid_owner:{owner!r}")
    if raw is None:
        return _invalid_policy("policy_absent", "policy_is_none")
    if not isinstance(raw, Mapping):
        return _invalid_policy("policy_invalid", "policy_not_mapping")

    for key in raw:
        if _is_retired_key(key):
            return _invalid_policy("policy_retired_key", f"retired_key:{key}")
        if key not in _ALLOWED_POLICY_KEYS:
            return _invalid_policy("policy_invalid", f"unexpected_key:{key!r}")

    version = raw.get("version")
    if type(version) is not int or version != POLICY_VERSION:
        return _invalid_policy("policy_invalid", f"version_must_be_{POLICY_VERSION}:{version!r}")

    raw_boards = raw.get("boards")
    if not isinstance(raw_boards, (list, tuple)) or len(raw_boards) == 0:
        return _invalid_policy("policy_invalid", "boards_must_be_non_empty_list")

    parsed_boards: list[BoardPolicy] = []
    seen_pairs: set[tuple[str, str | None]] = set()

    for idx, entry in enumerate(raw_boards):
        if not isinstance(entry, Mapping):
            return _invalid_policy("policy_invalid", f"boards[{idx}]_not_mapping")
        for key in entry:
            if _is_retired_key(key):
                return _invalid_policy("policy_retired_key", f"retired_key:boards[{idx}].{key}")
            if key not in _ALLOWED_BOARD_POLICY_KEYS:
                return _invalid_policy("policy_invalid", f"unexpected_key:boards[{idx}].{key!r}")

        board_slug = _validate_board_slug(entry.get("board"))
        if board_slug is None:
            return _invalid_policy(
                "policy_invalid",
                f"boards[{idx}].board_invalid:{entry.get('board')!r}",
            )

        raw_tenant = entry.get("tenant", None)
        if raw_tenant is None:
            tenant: str | None = None
        elif type(raw_tenant) is str and watchdog.SAFE_TOKEN_RE.fullmatch(raw_tenant) and not _has_control_chars(raw_tenant):
            tenant = raw_tenant
        else:
            return _invalid_policy(
                "policy_invalid",
                f"boards[{idx}].tenant_invalid:{raw_tenant!r}",
            )

        raw_act = entry.get("activity_tools", False)
        if type(raw_act) is not bool:
            return _invalid_policy(
                "policy_invalid",
                f"boards[{idx}].activity_tools_not_bool:{raw_act!r}",
            )

        if raw_act and tenant is None:
            return _invalid_policy(
                "tenant_required",
                f"boards[{idx}]({board_slug})_requires_non_null_tenant",
            )

        pair = (board_slug, tenant)
        if pair in seen_pairs:
            return _invalid_policy(
                "policy_invalid",
                f"duplicate_board_tenant:{pair!r}",
            )
        seen_pairs.add(pair)

        parsed_boards.append(
            BoardPolicy(
                board=board_slug,
                tenant=tenant,
                activity_tools=raw_act,
            )
        )

    if "self_delivery" in raw and raw["self_delivery"] is None:
        return _invalid_policy("self_delivery_origin_invalid", "self_delivery_not_mapping")
    self_delivery, sd_reason, sd_detail = _validate_self_delivery(
        raw.get("self_delivery"),
        owner=clean_owner,
    )
    if sd_reason is not None:
        return _invalid_policy(sd_reason, sd_detail)

    return PolicyLoadResult(
        ok=True,
        policy=HostPolicy(
            version=POLICY_VERSION,
            owner=clean_owner,
            boards=tuple(parsed_boards),
            self_delivery=self_delivery,
        ),
        code="ok",
        reason="ok",
    )


def load_policy(
    scope: PluginScope,
    *,
    at_register: bool = False,
    check_session: bool = True,
    read_status: Callable[[], Any] | None = None,
) -> PolicyLoadResult:
    """Read and validate policy via ctx.get_config('policy'), only while scope_ok holds."""
    sres = scope_ok(
        scope,
        at_register=at_register,
        check_session=check_session,
        read_status=read_status,
    )
    if not sres.ok or sres.owner is None:
        return PolicyLoadResult(
            ok=False,
            policy=None,
            code="unqualified_binding",
            reason=sres.reason,
            detail=sres.detail,
        )

    get_cfg = getattr(scope.ctx, "get_config", None)
    if not callable(get_cfg):
        return _invalid_policy("policy_read_error", "ctx_get_config_missing")
    try:
        raw = get_cfg(POLICY_CONFIG_KEY)
    except Exception as exc:
        return _invalid_policy("policy_read_error", f"{type(exc).__name__}:{exc}")

    if raw is None:
        return _invalid_policy("policy_absent", "policy_key_absent")

    return validate_policy(raw, owner=sres.owner)


@dataclass(frozen=True)
class _ResolvedCardAuth:
    resolution: PrincipalResolution
    board_policy: BoardPolicy | None = None
    snapshot: card_predicate.CardSnapshot | None = None
    tenant: str | None = None


def _resolve_card_auth(
    scope: PluginScope,
    policy: HostPolicy | None,
    *,
    board: str,
    task_id: str,
    run_id: int,
    snapshot_revalidator: Callable[[str, str | None, str], card_predicate.CardSnapshot | None] | None = None,
    at_register: bool = False,
    raise_on_revalidator_error: bool = False,
) -> _ResolvedCardAuth:
    """Shared scope/policy/snapshot/grant resolution for principal, service, and inspection."""
    sres = scope_ok(scope, at_register=at_register, check_session=True)
    if not sres.ok or sres.owner is None:
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="unqualified_binding",
                reason=sres.reason,
                detail=sres.detail,
            )
        )
    owner = sres.owner

    if not isinstance(policy, HostPolicy) or policy.owner != owner:
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="unqualified_binding",
                reason="policy_absent_or_mismatched",
            )
        )

    clean_board = _validate_board_slug(board)
    if clean_board is None:
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="unqualified_binding",
                reason="invalid_board",
            )
        )
    if type(task_id) is not str or not card_predicate.TASK_ID_RE.fullmatch(task_id):
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="unqualified_binding",
                reason="invalid_task_id",
            )
        )
    if type(run_id) is not int or run_id <= 0:
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="unqualified_binding",
                reason="invalid_run_id",
            )
        )

    board_entries = policy.entries_for_board(clean_board)
    if not board_entries:
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="unqualified_binding",
                reason="board_not_approved",
            )
        )
    if all(entry.tenant is None for entry in board_entries):
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="tenant_required",
                reason="tenant_required",
                detail="policy_tenant_null",
            )
        )

    query_tenant = board_entries[0].tenant if len(board_entries) == 1 else None
    revalidator = host_board.revalidate_card_snapshot if snapshot_revalidator is None else snapshot_revalidator
    try:
        snap = revalidator(clean_board, query_tenant, task_id)
    except Exception as exc:
        if raise_on_revalidator_error:
            raise handoff.HandoffError(
                f"Board snapshot unavailable for {clean_board!r}: {exc}",
                code="storage_unavailable",
            ) from exc
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="unqualified_binding",
                reason="snapshot_unavailable",
                detail=f"{type(exc).__name__}:{exc}",
            )
        )

    if snap is None or not isinstance(snap, card_predicate.CardSnapshot):
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="unqualified_binding",
                reason="task_not_found",
            )
        )
    if snap.board_archived:
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="unqualified_binding",
                reason="board_archived",
            )
        )
    if snap.board_identity != clean_board or snap.task.id != task_id:
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="unqualified_binding",
                reason="scope_mismatch",
            )
        )

    card_tenant = snap.task.tenant
    if card_tenant is None or (type(card_tenant) is str and not card_tenant.strip()):
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="tenant_required",
                reason="tenant_required",
                detail="card_tenant_null",
            )
        )
    if type(card_tenant) is not str:
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="tenant_required",
                reason="tenant_required",
                detail="card_tenant_non_string",
            )
        )
    if snap.tenant is not None and snap.tenant != card_tenant:
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="unqualified_binding",
                reason="tenant_mismatch",
            ),
            snapshot=snap,
            tenant=card_tenant,
        )
    if query_tenant is not None and card_tenant != query_tenant:
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="unqualified_binding",
                reason="tenant_mismatch",
            ),
            snapshot=snap,
            tenant=card_tenant,
        )

    board_policy = policy.find_board_entry(clean_board, card_tenant)
    if board_policy is None:
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="unqualified_binding",
                reason="scope_not_approved",
                detail=f"unapproved_pair:({clean_board},{card_tenant})",
            ),
            snapshot=snap,
            tenant=card_tenant,
        )
    if board_policy.tenant is None or board_policy.tenant != card_tenant:
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="tenant_required",
                reason="tenant_required",
            ),
            board_policy=board_policy,
            snapshot=snap,
            tenant=card_tenant,
        )

    if snap.task.current_run_id != run_id or snap.task.status not in ("running", "in_progress"):
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="unqualified_binding",
                reason="stale_run",
            ),
            board_policy=board_policy,
            snapshot=snap,
            tenant=card_tenant,
        )
    active_run = next((r for r in snap.runs if r.id == run_id), None)
    if active_run is None or active_run.status != "running" or active_run.ended_at is not None:
        return _ResolvedCardAuth(
            resolution=PrincipalResolution(
                ok=False,
                principal=None,
                code="unqualified_binding",
                reason="run_not_open",
            ),
            board_policy=board_policy,
            snapshot=snap,
            tenant=card_tenant,
        )

    principal = handoff.PrincipalContext(
        principal_id=owner,
        scope=handoff.Scope(
            board_id=clean_board,
            tenant_id=card_tenant,
            task_id=task_id,
            manual_run_id=run_id,
        ),
        persona_id=None,
    )
    return _ResolvedCardAuth(
        resolution=PrincipalResolution(
            ok=True,
            principal=principal,
            code="ok",
            reason="ok",
        ),
        board_policy=board_policy,
        snapshot=snap,
        tenant=card_tenant,
    )


def _enforce_bound_card_auth(
    auth: _ResolvedCardAuth,
    *,
    expected_bound: handoff.PrincipalContext | None,
    operation: str | None,
) -> tuple[BoardPolicy, card_predicate.CardSnapshot, str] | None:
    """Enforce consistent trusted tenant/scope/principal, activity opt-in, and task-owner integrity."""
    res = auth.resolution
    if res.code == "tenant_required":
        raise handoff.HandoffError(
            "Non-null tenant is required for H1/activity operations",
            code="tenant_required",
        )
    if (
        expected_bound is not None
        and auth.tenant is not None
        and auth.tenant != expected_bound.scope.tenant_id
    ):
        raise handoff.ScopeMismatchError(
            "Trusted card tenant changed during operation resolution"
        )
    if (
        not res.ok
        or res.principal is None
        or auth.board_policy is None
        or auth.snapshot is None
        or auth.tenant is None
    ):
        return None
    principal = res.principal
    if expected_bound is not None:
        if principal.principal_id != expected_bound.principal_id:
            return None
        if principal.scope != expected_bound.scope:
            raise handoff.ScopeMismatchError(
                "Trusted card scope changed during operation resolution"
            )
    if operation in (watchdog.OP_PROGRESS, watchdog.OP_MANUAL_HEARTBEAT):
        if not auth.board_policy.activity_tools:
            raise handoff.AuthorizationError(
                "Activity tools are not enabled for this board/tenant"
            )
    if operation in (
        watchdog.OP_HANDOFF_SEND,
        watchdog.OP_PROGRESS,
        watchdog.OP_MANUAL_HEARTBEAT,
    ):
        assignee_norm = _validate_profile_id(auth.snapshot.task.assignee)
        if assignee_norm is None or assignee_norm != principal.principal_id:
            raise handoff.AuthorizationError(
                "Only current task assignee may perform this operation"
            )
    return (auth.board_policy, auth.snapshot, auth.tenant)


def resolve_principal_for(
    scope: PluginScope,
    policy: HostPolicy | None,
    *,
    board: str,
    task_id: str,
    run_id: int,
    snapshot_revalidator: Callable[[str, str | None, str], card_predicate.CardSnapshot | None] | None = None,
    at_register: bool = False,
) -> PrincipalResolution:
    """Resolve scoped PrincipalContext for (board, task_id, run_id)."""
    return _resolve_card_auth(
        scope,
        policy,
        board=board,
        task_id=task_id,
        run_id=run_id,
        snapshot_revalidator=snapshot_revalidator,
        at_register=at_register,
        raise_on_revalidator_error=False,
    ).resolution


def build_host_h1_runtime(
    scope: PluginScope,
    *,
    service: handoff.OfflineHandoffService | None = None,
    scoped_service_resolver: Callable[[str, str, int], handoff.OfflineHandoffService | None] | None = None,
    policy_loader: Callable[[], PolicyLoadResult] | None = None,
    initial_policy_loader: Callable[[], PolicyLoadResult] | None = None,
    snapshot_revalidator: Callable[[str, str | None, str], card_predicate.CardSnapshot | None] | None = None,
    inspection_resolver: Callable[[], handoff.SyntheticInspection | None] | None = None,
    scoped_inspection_resolver: Callable[[str, str, int], handoff.SyntheticInspection | None] | None = None,
) -> watchdog.OfflineH1Runtime | None:
    """Build a scoped watchdog.OfflineH1Runtime when policy is valid, else None (keeps unqualified_binding)."""
    loader = (lambda: load_policy(scope)) if policy_loader is None else policy_loader
    init_loader = loader if initial_policy_loader is None else initial_policy_loader
    initial = init_loader()
    if not initial.ok or initial.policy is None:
        return None

    def _scoped_resolver(board: str, task_id: str, run_id: int) -> handoff.PrincipalContext | None:
        pol_res = loader()
        if not pol_res.ok or pol_res.policy is None:
            return None
        res = resolve_principal_for(
            scope,
            pol_res.policy,
            board=board,
            task_id=task_id,
            run_id=run_id,
            snapshot_revalidator=snapshot_revalidator,
        )
        if res.ok and res.principal is not None:
            return res.principal
        if res.code == "tenant_required":
            raise handoff.HandoffError(
                "Non-null tenant is required for H1/activity operations",
                code="tenant_required",
            )
        return None

    runtime = watchdog.OfflineH1Runtime(
        service=service,
        scoped_service_resolver=scoped_service_resolver,
        scoped_principal_resolver=_scoped_resolver,
        inspection_resolver=inspection_resolver,
        scoped_inspection_resolver=scoped_inspection_resolver,
    )

    if (
        service is not None
        or scoped_service_resolver is not None
        or scoped_inspection_resolver is not None
    ):
        def _revalidate_bound(bound: handoff.PrincipalContext, operation: str) -> bool:
            pol_res = loader()
            if not pol_res.ok or pol_res.policy is None:
                return False
            auth = _resolve_card_auth(
                scope,
                pol_res.policy,
                board=bound.scope.board_id,
                task_id=bound.scope.task_id,
                run_id=bound.scope.manual_run_id,
                snapshot_revalidator=snapshot_revalidator,
                raise_on_revalidator_error=False,
            )
            return (
                _enforce_bound_card_auth(
                    auth,
                    expected_bound=bound,
                    operation=operation,
                )
                is not None
            )

        bound_svc: Callable[[handoff.PrincipalContext, str], handoff.OfflineHandoffService | None] | None = None
        if scoped_service_resolver is not None:
            def _bound_svc(
                bound: handoff.PrincipalContext, operation: str
            ) -> handoff.OfflineHandoffService | None:
                if not _revalidate_bound(bound, operation):
                    return None
                return scoped_service_resolver(
                    bound.scope.board_id,
                    bound.scope.task_id,
                    bound.scope.manual_run_id,
                )
            bound_svc = _bound_svc

        bound_insp: Callable[[handoff.PrincipalContext, str], handoff.SyntheticInspection | None] | None = None
        verified_insp: Callable[[handoff.PrincipalContext, str], handoff.SyntheticInspection | None] | None = None
        if scoped_inspection_resolver is not None:
            def _bound_insp(
                bound: handoff.PrincipalContext, operation: str
            ) -> handoff.SyntheticInspection | None:
                if not _revalidate_bound(bound, operation):
                    raise handoff.HandoffError(
                        "Qualified bound inspection context is unavailable",
                        code="unqualified_binding",
                    )
                return scoped_inspection_resolver(
                    bound.scope.board_id,
                    bound.scope.task_id,
                    bound.scope.manual_run_id,
                )
            bound_insp = _bound_insp

            def _verified_insp(
                bound: handoff.PrincipalContext, operation: str
            ) -> handoff.SyntheticInspection | None:
                del operation
                return scoped_inspection_resolver(
                    bound.scope.board_id,
                    bound.scope.task_id,
                    bound.scope.manual_run_id,
                )
            verified_insp = _verified_insp

        def _bound_write_preparer(
            bound: handoff.PrincipalContext, operation: str
        ) -> Callable[[Any], None]:
            def _prepare(cur: Any) -> None:
                del cur
                if not _revalidate_bound(bound, operation):
                    raise handoff.HandoffError(
                        "Qualified persistent H1 storage service is unavailable",
                        code="unqualified_binding",
                    )
            return _prepare

        runtime._set_bound_resolvers(
            bound_service_resolver=bound_svc,
            bound_inspection_resolver=bound_insp,
            bound_write_preparer=_bound_write_preparer,
            verified_inspection_consumer=verified_insp,
        )

    return runtime


def has_read_error(mapping: Any) -> bool:
    """Detect native fail-open fallback reads via the read_error attribute without importing the class."""
    return getattr(mapping, "read_error", None) is not None


def _refused(reason: str, detail: str | None = None) -> OrchestratorResolution:
    return OrchestratorResolution(
        status="refused",
        profile=None,
        source=None,
        reason=reason,
        detail=detail,
    )


def resolve_board_orchestrator(
    slug: str,
    *,
    root_config: Mapping[str, Any] | Callable[[], Mapping[str, Any]],
    board_exists: Callable[[str], bool],
    profile_exists: Callable[[str], bool],
    served_profiles: Iterable[str] | Callable[[], Iterable[str] | None],
    board_snapshot: Any = None,
) -> OrchestratorResolution:
    """Pure board-orchestrator resolver over one in-memory root mapping.

    Never reads files, never caches, and never falls back to card assignee, project_profile,
    ambient/active profile, owner, first served profile, or any non-default home config.
    """
    del board_snapshot  # Accepted for signature compatibility; never read for routing.

    # Step 1: Read mapping and fail closed on source exception or read_error attribute.
    if callable(root_config):
        try:
            mapping = root_config()
        except Exception as exc:
            return _refused(
                "orchestrator_source_unreadable",
                f"source_error:{type(exc).__name__}:{exc}",
            )
    else:
        mapping = root_config

    if has_read_error(mapping):
        err = getattr(mapping, "read_error", None)
        return _refused(
            "orchestrator_source_unreadable",
            f"read_error:{type(err).__name__}",
        )
    if not isinstance(mapping, Mapping):
        return _refused(
            "orchestrator_source_unreadable",
            f"root_config_not_mapping:{type(mapping).__name__}",
        )

    # Step 2: Inspect override path plugins.entries.hermes-kanban-manual.settings.boards.
    # Override blast radius:
    # - Whole-section void: non-mapping settings/boards section, or any unknown/invalid/'default'/non-existent
    #   board slug (including hard-deleted board leftovers). Zero boards map.
    # - Per-board refusal: unknown/'custom'/non-existent profile or malformed entry under an EXISTING slug.
    #   Only that board fails closed (never falling back to base); other boards resolve normally.
    boards_section: Mapping[str, Any] | None = None
    plugins_val = mapping.get("plugins")
    if plugins_val is not None:
        if not isinstance(plugins_val, Mapping):
            return _refused("orchestrator_override_invalid", "non_mapping:plugins")
        entries_val = plugins_val.get("entries")
        if entries_val is not None:
            if not isinstance(entries_val, Mapping):
                return _refused("orchestrator_override_invalid", "non_mapping:plugins.entries")
            plugin_entry = entries_val.get(PLUGIN_ID)
            if plugin_entry is not None:
                if not isinstance(plugin_entry, Mapping):
                    return _refused(
                        "orchestrator_override_invalid",
                        f"non_mapping:plugins.entries.{PLUGIN_ID}",
                    )
                if "settings" in plugin_entry:
                    settings_val = plugin_entry["settings"]
                    if not isinstance(settings_val, Mapping):
                        return _refused("orchestrator_override_invalid", "non_mapping:settings")
                    if "boards" in settings_val:
                        raw_boards = settings_val["boards"]
                        if not isinstance(raw_boards, Mapping):
                            return _refused(
                                "orchestrator_override_invalid",
                                "non_mapping:settings.boards",
                            )
                        boards_section = raw_boards

    # Whole-section void check across ALL override keys before evaluating per-board entries.
    if boards_section:
        for raw_key in boards_section:
            valid_key = _validate_board_slug(raw_key)
            if valid_key is None:
                return _refused(
                    "orchestrator_override_invalid",
                    f"unknown_board:{raw_key!r}",
                )
            try:
                exists = bool(board_exists(valid_key))
            except Exception as exc:
                return _refused(
                    "orchestrator_override_invalid",
                    f"unknown_board:{valid_key}:check_error:{type(exc).__name__}",
                )
            if not exists:
                return _refused(
                    "orchestrator_override_invalid",
                    f"unknown_board:{valid_key}",
                )

    clean_slug = _validate_board_slug(slug)
    if clean_slug is None:
        return _refused(
            "orchestrator_override_invalid",
            f"unknown_board:{slug!r}",
        )

    # Step 3: Per-board override resolution (if target slug has an entry under boards_section).
    candidate_profile: str | None = None
    candidate_source: str | None = None

    if boards_section and clean_slug in boards_section:
        entry = boards_section[clean_slug]
        if not isinstance(entry, Mapping):
            return _refused(
                "orchestrator_override_invalid",
                f"malformed:{clean_slug}:entry_not_mapping",
            )
        if "orchestrator_profile" not in entry:
            return _refused(
                "orchestrator_override_invalid",
                f"malformed:{clean_slug}:missing_orchestrator_profile",
            )
        raw_ov = entry["orchestrator_profile"]
        if type(raw_ov) is not str or not raw_ov.strip():
            return _refused(
                "orchestrator_override_invalid",
                f"unknown_profile:{clean_slug}:empty_or_non_string",
            )
        norm_ov = _validate_profile_id(raw_ov)
        if norm_ov is None:
            return _refused(
                "orchestrator_override_invalid",
                f"unknown_profile:{clean_slug}:{raw_ov!r}",
            )
        try:
            ov_exists = bool(profile_exists(norm_ov))
        except Exception as exc:
            return _refused(
                "orchestrator_override_invalid",
                f"unknown_profile:{clean_slug}:check_error:{type(exc).__name__}",
            )
        if not ov_exists:
            return _refused(
                "orchestrator_override_invalid",
                f"unknown_profile:{clean_slug}:{norm_ov}",
            )
        candidate_profile = norm_ov
        candidate_source = "override"
    else:
        # Step 4: Base kanban.orchestrator_profile (no fallback to native "" = default).
        kanban_val = mapping.get("kanban")
        if not isinstance(kanban_val, Mapping):
            return _refused("orchestrator_base_unset", "kanban_section_missing")
        raw_base = kanban_val.get("orchestrator_profile")
        if type(raw_base) is not str or not raw_base.strip():
            return _refused("orchestrator_base_unset", "base_missing_or_empty")
        norm_base = _validate_profile_id(raw_base)
        if norm_base is None:
            return _refused(
                "orchestrator_base_invalid",
                f"invalid_profile:{raw_base!r}",
            )
        try:
            base_exists = bool(profile_exists(norm_base))
        except Exception as exc:
            return _refused(
                "orchestrator_base_invalid",
                f"profile_check_error:{type(exc).__name__}",
            )
        if not base_exists:
            return _refused(
                "orchestrator_base_invalid",
                f"profile_not_found:{norm_base}",
            )
        candidate_profile = norm_base
        candidate_source = "base"

    # Step 5: Mapped profile must be in served_profiles.
    if callable(served_profiles):
        try:
            raw_served = served_profiles()
        except Exception as exc:
            return _refused(
                "orchestrator_not_served",
                f"served_profiles_error:{type(exc).__name__}",
            )
    else:
        raw_served = served_profiles

    if raw_served is None or isinstance(raw_served, (str, bytes, bytearray, Mapping)):
        return _refused("orchestrator_not_served", "served_profiles_unavailable")

    served_set: set[str] = set()
    try:
        for item in raw_served:
            norm_item = _validate_profile_id(item)
            if norm_item is not None:
                served_set.add(norm_item)
    except Exception as exc:
        return _refused(
            "orchestrator_not_served",
            f"served_profiles_error:{type(exc).__name__}",
        )

    if candidate_profile not in served_set:
        return _refused(
            "orchestrator_not_served",
            f"profile={candidate_profile},source={candidate_source}",
        )

    return OrchestratorResolution(
        status="mapped",
        profile=candidate_profile,
        source=candidate_source,
        reason="ok",
        detail=None,
    )


class BoardOrchestratorResolver:
    """Pure BoardOrchestratorResolver over an injected root-config source."""

    def __init__(
        self,
        *,
        root_config_source: Mapping[str, Any] | Callable[[], Mapping[str, Any]],
        board_exists: Callable[[str], bool],
        profile_exists: Callable[[str], bool],
        served_profiles: Iterable[str] | Callable[[], Iterable[str] | None],
    ) -> None:
        if not isinstance(root_config_source, Mapping) and not callable(root_config_source):
            raise TypeError("root_config_source must be a mapping or callable")
        if not callable(board_exists):
            raise TypeError("board_exists must be callable")
        if not callable(profile_exists):
            raise TypeError("profile_exists must be callable")
        self._root_config_source = root_config_source
        self._board_exists = board_exists
        self._profile_exists = profile_exists
        self._served_profiles = served_profiles

    def resolve(
        self,
        slug: str,
        board_snapshot: Any = None,
    ) -> OrchestratorResolution:
        return resolve_board_orchestrator(
            slug,
            root_config=self._root_config_source,
            board_exists=self._board_exists,
            profile_exists=self._profile_exists,
            served_profiles=self._served_profiles,
            board_snapshot=board_snapshot,
        )


def _read_process_served_profiles() -> tuple[str, ...] | None:
    """Read served_profiles from the process home's gateway_state.json."""
    status = _gateway_status.read_runtime_status()
    if not isinstance(status, Mapping):
        return None
    raw_served = status.get("served_profiles")
    if not isinstance(raw_served, (list, tuple)):
        return None
    served: list[str] = []
    for item in raw_served:
        norm = _validate_profile_id(item)
        if norm is not None and norm not in served:
            served.append(norm)
    return tuple(served)


def _root_board_exists(slug: str) -> bool:
    """Native board existence check (archived tombstones count as existing)."""
    return bool(_kanban_db.board_exists(slug))


def _root_profile_exists(name: str) -> bool:
    """Root-anchored profile existence check."""
    return bool(profile_exists(name))


def build_root_orchestrator_resolver() -> BoardOrchestratorResolver:
    """Build a BoardOrchestratorResolver backed by published load_root_config().

    Reads the default root home's merged config afresh on every resolve() call (no plugin-level
    cache, no reload required; never reads ctx.get_config or non-root profiles). Board existence
    comes from native board_exists (tombstoned archived boards count as existing), profile
    existence from root-anchored profile_exists, and served_profiles from the process home's
    gateway_state.json.
    """

    def _read_root() -> Mapping[str, Any]:
        try:
            return load_root_config()
        except SystemExit as exc:
            raise RuntimeError(f"{type(exc).__name__}: {exc}") from exc

    return BoardOrchestratorResolver(
        root_config_source=_read_root,
        board_exists=_root_board_exists,
        profile_exists=_root_profile_exists,
        served_profiles=_read_process_served_profiles,
    )


# ── Compatibility detectors for host policy couplings ──


def check_normalize_profile_name_compat(profiles_module: Any = None) -> tuple[bool, str]:
    mod = _hermes_profiles if profiles_module is None else profiles_module
    fn = getattr(mod, "normalize_profile_name", None)
    if not callable(fn):
        return (False, "normalize_profile_name_incompatible")
    try:
        inspect.signature(fn).bind("default")
        if fn("Default") != "default" or fn("  Test_1 ") != "test_1":
            return (False, "normalize_profile_name_incompatible")
        try:
            fn("")
            return (False, "normalize_profile_name_incompatible")
        except ValueError:
            pass
        try:
            fn(123)
            return (False, "normalize_profile_name_incompatible")
        except ValueError:
            pass
    except Exception:
        return (False, "normalize_profile_name_incompatible")
    return (True, "ok")


def check_profile_exists_compat(profiles_module: Any = None) -> tuple[bool, str]:
    mod = _hermes_profiles if profiles_module is None else profiles_module
    fn = getattr(mod, "profile_exists", None)
    if not callable(fn):
        return (False, "profile_exists_incompatible")
    try:
        inspect.signature(fn).bind("default")
        res_def = fn("default")
        res_bad = fn("../invalid")
        if type(res_def) is not bool or not res_def or res_bad is not False:
            return (False, "profile_exists_incompatible")
    except Exception:
        return (False, "profile_exists_incompatible")
    return (True, "ok")


def check_isolation_compat(isolation_module: Any = None) -> tuple[bool, str]:
    mod = _plugin_isolation if isolation_module is None else isolation_module
    fn = getattr(mod, "isolation_mode", None)
    marker = getattr(mod, "HOST_PROCESS_ENV", None)
    if not callable(fn) or marker != HOST_PROCESS_ENV_MARKER:
        return (False, "isolation_mode_incompatible")
    try:
        inspect.signature(fn).bind()
        inspect.signature(fn).bind({})
        val = fn({"plugins": {"isolation": "in_process"}})
        if type(val) is not str:
            return (False, "isolation_mode_incompatible")
    except Exception:
        return (False, "isolation_mode_incompatible")
    return (True, "ok")


def check_served_profiles_compat(status_module: Any = None) -> tuple[bool, str]:
    mod = _gateway_status if status_module is None else status_module
    fn = getattr(mod, "read_runtime_status", None)
    if not callable(fn):
        return (False, "served_profiles_incompatible")
    try:
        inspect.signature(fn).bind()
        inspect.signature(fn).bind(None)
    except (TypeError, ValueError):
        return (False, "served_profiles_incompatible")
    return (True, "ok")


def check_sdk_profiles_compat(
    ctx: Any = None,
    plugins_module: Any = None,
) -> tuple[bool, str]:
    mod = _hermes_plugins if plugins_module is None else plugins_module
    exc_cls = getattr(mod, "PluginHomeMoved", None)
    if not isinstance(exc_cls, type) or not issubclass(exc_cls, Exception):
        return (False, "sdk_profiles_incompatible")
    if ctx is not None:
        sdk_fn = getattr(ctx, "sdk_profiles", None)
        role_fn = getattr(ctx, "process_role", None)
        if not callable(sdk_fn) or not callable(role_fn):
            return (False, "sdk_profiles_incompatible")
        try:
            inspect.signature(sdk_fn).bind()
            inspect.signature(role_fn).bind()
            res = sdk_fn()
            if (
                not isinstance(res, tuple)
                or len(res) != 2
                or not isinstance(res[0], list)
                or type(res[1]) is not str
            ):
                return (False, "sdk_profiles_incompatible")
            role = role_fn()
            if type(role) is not str:
                return (False, "sdk_profiles_incompatible")
        except exc_cls:
            return (True, "ok")
        except Exception:
            return (False, "sdk_profiles_incompatible")
    return (True, "ok")


def check_read_error_attr_compat(sample_mapping: Any = None) -> tuple[bool, str]:
    """Verify read_error attribute detection on a sample fail-open mapping (class never imported)."""
    if sample_mapping is None:
        return (True, "ok")
    if isinstance(sample_mapping, Mapping) and has_read_error(sample_mapping):
        return (True, "ok")
    return (False, "read_error_attr_incompatible")


def check_policy_host_compat(ctx: Any = None) -> dict[str, tuple[bool, str]]:
    """Run all policy host-coupling compat detectors."""
    return {
        "normalize_profile_name": check_normalize_profile_name_compat(),
        "profile_exists": check_profile_exists_compat(),
        "isolation_mode": check_isolation_compat(),
        "served_profiles": check_served_profiles_compat(),
        "sdk_profiles": check_sdk_profiles_compat(ctx),
        "read_error_attr": check_read_error_attr_compat(),
    }


# ── Compatibility detectors for orchestrator source ──


def check_load_root_config_compat(config_effective_module: Any = None) -> tuple[bool, str]:
    """Verify published hermes_cli.config_effective load_root_config / RootConfigUnavailable contract."""
    mod = _config_effective if config_effective_module is None else config_effective_module
    fn = getattr(mod, "load_root_config", None)
    exc_cls = getattr(mod, "RootConfigUnavailable", None)
    if not callable(fn):
        return (False, "load_root_config_incompatible")
    if not isinstance(exc_cls, type) or not issubclass(exc_cls, Exception):
        return (False, "load_root_config_incompatible")
    if config_effective_module is None and (
        fn is not load_root_config or exc_cls is not RootConfigUnavailable
    ):
        return (False, "load_root_config_incompatible")
    try:
        inspect.signature(fn).bind()
        result = fn()
    except exc_cls:
        return (True, "ok")
    except Exception:
        return (False, "load_root_config_incompatible")
    if not isinstance(result, Mapping):
        return (False, "load_root_config_incompatible")
    return (True, "ok")


def check_board_exists_compat(kanban_db_module: Any = None) -> tuple[bool, str]:
    """Verify native hermes_cli.kanban_db.board_exists contract."""
    mod = _kanban_db if kanban_db_module is None else kanban_db_module
    fn = getattr(mod, "board_exists", None)
    if not callable(fn):
        return (False, "board_exists_incompatible")
    try:
        inspect.signature(fn).bind("default")
        res_def = fn("default")
        res_probe = fn("nonexistent_s4b_probe")
        if res_def is not True or type(res_probe) is not bool:
            return (False, "board_exists_incompatible")
    except Exception:
        return (False, "board_exists_incompatible")
    return (True, "ok")


def check_orchestrator_source_compat(
    *,
    sample_failed_mapping: Any = None,
    config_effective_module: Any = None,
    kanban_db_module: Any = None,
    profiles_module: Any = None,
    status_module: Any = None,
) -> dict[str, tuple[bool, str]]:
    """Run all orchestrator-source host-coupling compat detectors."""
    return {
        "load_root_config": check_load_root_config_compat(config_effective_module),
        "board_exists": check_board_exists_compat(kanban_db_module),
        "profile_exists": check_profile_exists_compat(profiles_module),
        "served_profiles": check_served_profiles_compat(status_module),
        "read_error_attr": check_read_error_attr_compat(sample_failed_mapping),
    }
