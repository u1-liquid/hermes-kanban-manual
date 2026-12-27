"""Pure manual-run card staleness predicate over trusted board snapshot rows.

Design goals:
- Pure, deterministic, side-effect-free decision on caller-supplied consistent
  trusted snapshot rows and an explicit clock (`now_ts`), reusable by future
  scanner or receiver components without session binding, source metadata, or
  an in-memory claim comment watermark.
- Strict fail-closed validation on malformed/ambiguous snapshot data, ordering,
  approval scope, or clock skew.
- Cold-restart state reconstruction solely from ordered `task_comments`.

Bounded Evidence Contract (`normalize_progress_evidence`):
- A progress comment counts as meaningful owner progress only when:
  1. Authored by exact card owner (`comment.author == task.assignee`).
  2. Anchored at the start of the stripped body:
     `[manual-progress run=<active_run_id>] <payload>`.
  3. Proven post-start: `comment.created_at > run.started_at`, or same-second
     with verified sub-second proof (`comment.created_at_ns > run.started_at_ns`),
     or strictly after an earlier proven post-start comment. Pre-start comments
     are ignored; unproved same-start-second progress/release cannot reset.
  4. Payload is non-empty, contains no NUL or non-printable control characters
     (other than CR/LF/TAB), and does not contain any `[manual-*` control
     marker anywhere in the payload (mixed control markers are rejected as
     non-evidence without granting wait/release control authority).
  5. Concrete artifact tokens are extracted and protected after Unicode NFKC +
     casefold normalization BEFORE timestamp/metadata stripping so dates inside
     paths (`reports/2026-01-01.json`) and `:line[:col]` locators
     (`src/app.py:12:30`) remain intact and distinct.
  6. Timestamp/metadata spans (dates, clock times including trailing sentence
     periods and `ts=/timestamp=/time=/epoch=` fields, Unix epochs, timezone
     tags, ACK/ok/了解/承知 markers, heartbeat/reminder/keepalive annotations,
     and `seq/attempt/retry` counters) are stripped outside protected artifacts
     before clause-level extraction.
  7. Positive bounded evidence units are required BOTH for acceptance AND for
     canonical identity — never a bare artifact reference embedded in
     in-progress/negated prose, never a partial count without a completed
     outcome, and never residual non-evidence prose text. Clauses are parsed
     into canonical units from four bounded syntactic families:
     (a) Quantified completed outcomes (e.g. `テスト12件通過`, `12 tests passed`,
         `errors=0`; partial counts like `テスト12件実行中` do not match).
     (b) Japanese completed outcome + artifact or target clauses (e.g.
         `生成 reports/2026-01-01.json`, `src/app.py を修正完了`, `ビルド成功`,
         `認証バグを修正完了`), rejecting clause-local negation and explicit
         non-completed/progressive verbal inflections (`未/不/非/無`,
         `中/最中/途中/予定/待ち/せず/しない/していない/しています/している/
         してる/してます/しております/されている/んでいる/つつ/する/します/...`).
     (c) English completed outcome verb + concrete artifact or target clauses
         (e.g. `generated report.json`, `wrote src/app.py`, `merged PR #42`,
         `fixed parser bug`), rejecting clause-local negation/in-progress
         markers (`not`, `yet`, `still`, `waiting`, etc.) before the verb or
         immediately negating the span while preserving completed outcomes
         posted alongside incidental status in another clause or same-clause
         status prose.
     (d) Standalone concrete machine-evidence/locator records: file/path
         `:line[:col]` locators (`src/app.py:12:30`), digests (`sha256=...`),
         commits (`commit=...`), or exit codes (`exit=0`), either in a wordless
         clause (`src/app.py: exit=1`, `report.json sha256=...`) or retained as
         independent machine results alongside positive outcomes without
         consuming or being consumed by sibling outcomes.
     Direct target binding attaches only unbound, non-status target artifacts
     (`path`, `ref`, `version`) syntactically adjacent to an outcome or
     contiguous result cluster (`src/app.py: ...`, `report.json ...`,
     `... in src/app.py`), never unrelated artifacts owned by status prose
     (`waiting for PR #42`, `still working on src/app.py`,
     `src/app.py を確認中です`). The canonical dedup key is built strictly from
     the sorted unique extracted units (never from residual text), so trailing
     timestamps, incidental status before or after results, and result-order
     permutations collapse to the same key, while genuinely changed outcomes,
     independent machine results, or direct targets stay distinct.
  8. The canonicalized evidence key must be novel across the entire active run.
- Boundedness and limitations: this is a purely deterministic, bounded
  syntactic/morphological grammar over caller-supplied snapshot rows — it is
  NOT unrestricted NLP and performs NO I/O, filesystem, git, or CI
  artifact-existence or truthfulness checks (fabricated text matching the
  bounded grammar cannot be disproved syntactically; domain prose outside the
  bounded grammar will not reset the clock; Japanese explicit progressive
  inflections such as `〜ています`/`〜ている` fail closed uniformly rather than
  attempting lexical-aspect classification; and cross-clause coreference or
  long-range target attachment beyond direct syntactic adjacency is not
  inferred).
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
import json
import math
import re
from typing import Any, Optional
import unicodedata

STALE_THRESHOLD_SECONDS: int = 900

# Use \A...\Z (never $) so Python's regex engine cannot accept trailing LF bypasses.
_BOARD_IDENTITY_RE = re.compile(r"\A[a-z0-9][a-z0-9_-]*(?::[A-Za-z0-9._-]+)*\Z")
_OWNER_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
_TASK_ID_RE = re.compile(r"\At_[a-f0-9]+\Z")

# Anchored owner/run marker patterns preserving existing numeric run spellings.
_PROGRESS_MARKER_RE = re.compile(r"\A\[manual-progress\s+run=(\d+)\]\s+(\S.*)\Z", re.DOTALL)
_WAIT_MARKER_RE = re.compile(r"\A\[manual-wait\s+run=(\d+)\s+(hold|approval)\](?:\s+.*)?\Z", re.DOTALL)
_WAIT_RUN_PREFIX_RE = re.compile(r"\A\[manual-wait\s+run=(\d+)(?:\s|\])")
_RELEASE_MARKER_RE = re.compile(r"\A\[manual-release\s+run=(\d+)\](?:\s+(.*))?\Z", re.DOTALL)

_NESTED_CONTROL_PREFIXES = (
    "[manual-heartbeat",
    "[manual-reminder",
    "[manual-release",
    "[manual-wait",
    "[manual-progress",
)

# Placeholder using SOH (\x01) cannot collide with input because non-printable controls are rejected.
_ARTIFACT_PLACEHOLDER_RE = re.compile(r"\x01art(\d+)\x01")

# Concrete artifact patterns extracted BEFORE metadata stripping so embedded dates/line:col survive.
_ARTIFACT_PATH_RE = re.compile(
    r"(?<![a-z0-9_./:-])"
    r"(?:\.{1,2}/)?(?:[a-z0-9._-]+/)+[a-z0-9_-]+(?:\.[a-z0-9_-]+)*(?::\d+(?::\d+)?)?"
    r"(?![a-z0-9_/-]|\.[a-z0-9_-]|:\d)"
)
_ARTIFACT_FILENAME_RE = re.compile(
    r"(?<![a-z0-9_./:-])"
    r"[a-z0-9][a-z0-9_-]*(?:\.[a-z0-9_-]+)*"
    r"\.(?:py|pyi|js|mjs|cjs|ts|tsx|jsx|json|jsonl|ndjson|md|markdown|txt|out|diff|patch|log|"
    r"yaml|yml|toml|csv|tsv|xml|html|htm|css|scss|sh|bash|zsh|sql|db|sqlite|sqlite3|bin|tar|gz|"
    r"tgz|bz2|xz|zip|7z|pdf|png|jpg|jpeg|svg|gif|webp|c|h|cc|cpp|cxx|hpp|rs|go|java|kt|kts|rb|"
    r"php|pl|lua|r|m|swift|scala|ex|exs|erl|hs|ml|zig|nim|proto|graphql|gql|tf|hcl|nix|ini|cfg|"
    r"conf|lock|env|whl|jar|war|so|dylib|dll|exe|o|a|wasm|parquet|arrow|avro|xlsx|docx|pptx|"
    r"ipynb|rst|tex|adoc|org|spec|snap|pem|crt|key|pub|sig|asc|sha256|md5|sum)"
    r"(?::\d+(?::\d+)?)?"
    r"(?![a-z0-9_/-]|\.[a-z0-9_-]|:\d)"
)
_ARTIFACT_DIGEST_RE = re.compile(
    r"(?<![a-z0-9_])(sha256|sha1|sha512|md5|blake2b|digest|etag)(?:\s*[:=]\s*|\s+)([0-9a-f]{6,128})(?![a-z0-9_])"
)
_ARTIFACT_COMMIT_RE = re.compile(
    r"(?<![a-z0-9_])(commit|rev|revision)(?:\s*[:=]\s*|\s+)([0-9a-f]{7,40})(?![a-z0-9_])"
)
_ARTIFACT_EXIT_RE = re.compile(
    r"(?<![a-z0-9_])(exit(?:_code)?|rc|returncode)\s*[:=]\s*(\d+)(?![a-z0-9_])"
)
_ARTIFACT_REF_RE = re.compile(
    r"(?<![a-z0-9_])(pr|mr|issue|pull|ticket|card)\s*#(\d+)(?![a-z0-9_])"
)
_ARTIFACT_VERSION_RE = re.compile(
    r"(?<![a-z0-9_])"
    r"(patch|draft|diff|build|release|spec|schema|doc|plan|report|artifact|bundle|"
    r"package|image|binary|config|api|migration|test|tests|suite)"
    r"\s+(v\d+(?:\.\d+)*)(?![a-z0-9_])"
)
_PATH_EXT_RE = re.compile(r"\.[a-z][a-z0-9]*\Z")
_LINE_COL_SUFFIX_RE = re.compile(r":\d+(?::\d+)?\Z")

# Explicit timestamp/date/time/epoch patterns stripped after NFKC + casefold outside protected artifacts.
# Use ASCII/path lookarounds rather than \b so clock/date suffixes attached to CJK text or ending in "."
# are stripped without clipping fractional seconds or version numbers.
_TIMESTAMP_PATTERNS = (
    re.compile(
        r"(?<![0-9a-z_:/.-])(?:(?:ts|timestamp|time|epoch)\s*[:=]\s*|at\s+)?"
        r"\d{4}[-/.]\d{1,2}[-/.]\d{1,2}"
        r"(?:[t\s]\d{1,2}:\d{2}(?::\d{2}(?:\.\d+)?)?"
        r"(?:\s*(?:z|utc|gmt|jst|[+-]\d{2}:?\d{2}))?)?(?![0-9a-z_:/-]|\.[0-9a-z_])"
    ),
    re.compile(r"\d{4}年\d{1,2}月\d{1,2}日(?:\s*\d{1,2}時\d{1,2}分(?:\d{1,2}秒)?)?"),
    re.compile(r"\d{1,2}時\d{1,2}分(?:\d{1,2}秒)?"),
    re.compile(
        r"(?<![0-9a-z_:/.-])(?:(?:ts|timestamp|time|epoch)\s*[:=]\s*|at\s+)?"
        r"(?:[01]?\d|2[0-3]):[0-5]\d(?::[0-5]\d(?:\.\d+)?)?"
        r"(?:\s*(?:z|utc|gmt|jst|[+-]\d{2}:?\d{2}))?(?![0-9a-z_:/-]|\.[0-9a-z_])"
    ),
    re.compile(r"(?<![a-z0-9_])(?:ts|timestamp|time|epoch)\s*[:=]\s*\d+(?:\.\d+)?(?![0-9a-z_])"),
    re.compile(r"(?<![0-9a-z_:/.-])(?:1\d{9}|2\d{9}|1\d{12}|2\d{12})(?:\.\d+)?(?![0-9a-z_:/-]|\.[0-9a-z_])"),
    re.compile(r"(?<![0-9a-z_:/.-])[+-]\d{2}:?\d{2}(?![0-9a-z_:/-]|\.[0-9a-z_])"),
)

# Non-evidence metadata annotations stripped BEFORE clause extraction so standalone artifacts stay clean.
_METADATA_PATTERNS = (
    re.compile(
        r"(?<![a-z0-9_])(?:watchdog\s+reminder|keep\s*alive|heartbeat|hb|ping|pong|reminder|keepalive)"
        r"(?:\s*(?:#\s*\d+|no\.?\s*\d+|\d+\s*回目|\d+))?(?![a-z0-9_])"
    ),
    re.compile(
        r"(?<![a-z0-9_])(?:seq|attempt|retry)\s*(?:[:=#]\s*|\s+)\d+(?![a-z0-9_])"
    ),
    re.compile(
        r"(?<![a-z0-9_])(?:acknowledged|acked|ack|ok|okay|roger|noted|lgtm|utc|jst|gmt)(?![a-z0-9_])"
    ),
    re.compile(
        r"(?:ハートビート|リマインダー|リマインド|生存確認)"
        r"(?:\s*(?:#\s*\d+|\d+\s*回目|\d+))?"
    ),
    re.compile(
        r"(?:了解しました|承知しました|確認しました|了解|承知)(?=$|[\s。、,.;:!?()\[\]])"
    ),
)

# Split clauses on sentence/parenthetical/list boundaries while keeping decimal/thousand commas intact.
_CLAUSE_SPLIT_RE = re.compile(r"[\r\n;。、()\[\]|]+|,(?!\d)")

# Artifact kinds concrete enough to serve as standalone evidence units when a clause has no prose words
# or as independent machine records alongside positive outcomes.
_STANDALONE_ARTIFACT_KINDS: frozenset[str] = frozenset({"path_loc", "digest", "commit", "exit"})
# Non-exit standalone artifacts that may still bind to a verb only when no direct target or noun matches.
_BINDABLE_STANDALONE_ARTIFACT_KINDS: frozenset[str] = frozenset({"path_loc", "digest", "commit"})
# Artifact kinds that can bind as direct outcome targets without themselves being standalone machine results.
_TARGET_ARTIFACT_KINDS: frozenset[str] = frozenset({"path", "ref", "version"})

# Bounded Japanese positive outcome grammar (quantified outcomes, artifact outcomes, action/result clauses).
_JP_QTY_SUBJECT = (
    r"テスト|エラー|警告|失敗|差分|変更|修正|追加|削除|ファイル|行|コミット|ケース|項目|"
    r"チェック|アサーション|スペック|パッチ|バグ|課題|タスク"
)
_JP_QTY_UNIT = r"件|個|本|行|ファイル|テスト|ケース|箇所|項目|ステップ|コミット|バイト|kb|mb|gb|%"
_JP_QTY_OUTCOME = (
    r"通過|合格|成功|失敗|修正|追加|削除|更新|生成|作成|実装|検証|検出|解消|出力|変更|完了|済み|済"
)
_JP_ACTION_VERBS = (
    r"実装|修正|生成|作成|追加|削除|更新|出力|保存|書き込|書込|適用|反映|検証|計測|"
    r"抽出|変換|解析|移行|導入|改善|最適化|リファクタ|コミット|マージ|デプロイ|ビルド|コンパイル"
)
_JP_RESULT_WORDS = r"通過|合格|成功|失敗|完了|済み|解消|再現|特定"
# Never consume 'し' when it starts a negative, progressive, prospective, or volitional inflection,
# and never consume 'した' inside desiderative 'したい'/'したく'.
_JP_COMPLETION_SUFFIX = (
    r"(?:しました|した(?![いく])|されました|された|完了|済み|済|後|"
    r"し(?!(?:ない|ません|て(?:い|お|る|ま|な|た)|つつ|よう)))?"
)

_JP_QUANTIFIED_OUTCOME_RE = re.compile(
    rf"(?P<subject>{_JP_QTY_SUBJECT})?\s*"
    rf"(?P<count>\d+)\s*(?P<unit>{_JP_QTY_UNIT})\s*"
    rf"(?:の\s*)?(?P<outcome>{_JP_QTY_OUTCOME})"
    rf"{_JP_COMPLETION_SUFFIX}"
)
_JP_ART_BEFORE_OUTCOME_RE = re.compile(
    rf"(?P<art>\x01art\d+\x01)\s*(?:を|の|は|が|:)?\s*"
    rf"(?P<verb>{_JP_ACTION_VERBS}|{_JP_RESULT_WORDS})"
    rf"(?P<res>通過|合格|成功|失敗|解消|再現|特定)?"
    rf"{_JP_COMPLETION_SUFFIX}"
)
_JP_ART_AFTER_OUTCOME_RE = re.compile(
    rf"(?P<verb>{_JP_ACTION_VERBS})"
    rf"(?P<res>通過|合格|成功|失敗|解消|再現|特定)?"
    rf"{_JP_COMPLETION_SUFFIX}\s*(?::)?\s*"
    rf"(?P<art>\x01art\d+\x01)"
)
_JP_ACTION_OUTCOME_RE = re.compile(
    rf"(?P<prefix>[^\s\x01。、,.;:!?()\[\]:/]{{2,}}?)(?:を|の)?"
    rf"(?P<verb>{_JP_ACTION_VERBS})(?P<res>通過|合格|成功|失敗|解消|再現|特定)?"
    rf"{_JP_COMPLETION_SUFFIX}(?=$|[\s\x01。、,.;:!?()\[\]し])"
)
_JP_RESULT_OUTCOME_RE = re.compile(
    rf"(?P<prefix>[^\s\x01。、,.;:!?()\[\]:/]{{2,}}?)(?P<res>{_JP_RESULT_WORDS})"
)
_JP_CHATTY_PREFIXES: frozenset[str] = frozenset({
    "確認", "了解", "承知", "生存", "待機", "保留", "作業", "対応",
    "実行", "進行", "継続", "進捗", "状況", "状態", "ステータス",
    "引き続き", "変化", "結果", "最新", "更新",
})
_JP_NEGATION_PREFIXES = ("未", "不", "非", "無", "まだ")
# Morphological guard rejecting explicit progressive, prospective, passive-progressive, desiderative,
# and negative inflections immediately following a Japanese stem (fail-closed, not lexical-aspect NLP).
_JP_NEGATION_OR_INPROGRESS_SUFFIX_RE = re.compile(
    r"\A(?:"
    r"中|最中|途中|予定|待ち|見込み|つもり|前|なし|無し|"
    r"ない|ません|ず|ぬ|せず|できず|"
    r"する|します|しよう|したい|したく|"
    r"される|されます|されない|されません|されず|"
    r"しない|しません|"
    r"(?:(?:し|され)?て|んで)(?:"
    r"い(?:る|ます|た|ました|ない|ません)|"
    r"お(?:る|ります|り|った|りました)|"
    r"る|ます|た|ました|ない|ません"
    r")|"
    r"(?:し|され)?つつ(?:ある|あります)?|"
    r"できていない|できていません|できない|できません|"
    r"む|みます|もう|まない|みません|めない|めません|み(?:中|最中|途中|予定|待ち)"
    r")"
)

# Bounded English positive outcome grammar (quantified outcomes & completed verb + concrete target).
_EN_QUANTIFIED_OUTCOME_RE = re.compile(
    r"(?<![a-z0-9_])(?:"
    r"(?P<cnt1>\d+(?:\s*/\s*\d+)?)\s+"
    r"(?P<noun1>tests?|cases?|checks?|assertions?|specs?|files?|lines?|commits?|patches?|bugs?|issues?|"
    r"errors?|warnings?|failures?|items?|steps?|rows?|records?)\s+"
    r"(?P<verb1>passed|failed|fixed|added|removed|deleted|updated|changed|created|generated|written|"
    r"modified|verified|resolved|skipped|imported|exported|built|compiled)"
    r"|"
    r"(?P<cnt2>\d+(?:\s*/\s*\d+)?)\s+(?P<verb2>passed|failed|fixed|errors?|warnings?|failures?|skipped)"
    r"|"
    r"(?P<key3>errors?|warnings?|failures?|passed|failed|fixed|changed|added|deleted|skipped)"
    r"\s*[:=]\s*(?P<cnt3>\d+)"
    r")(?![a-z0-9_])"
)
_EN_OUTCOME_VERBS: frozenset[str] = frozenset({
    "implemented", "wrote", "written", "generated", "created", "built",
    "compiled", "fixed", "patched", "merged", "committed", "pushed",
    "deployed", "published", "verified", "validated", "passed", "failed",
    "succeeded", "completed", "drafted", "added", "removed", "deleted",
    "refactored", "resolved", "reproduced", "isolated", "benchmarked",
    "exported", "uploaded", "applied", "migrated", "extracted", "parsed",
    "formatted", "linted", "tested", "updated", "proven", "opened",
    "closed", "reverted", "saved", "recorded", "produced", "emitted",
    "archived", "tagged", "released",
})
_EN_ARTIFACT_NOUNS: frozenset[str] = frozenset({
    "patch", "patches", "diff", "diffs", "commit", "commits", "branch",
    "pr", "mr", "test", "tests", "suite", "spec", "specs", "schema",
    "migration", "build", "binary", "bundle", "package", "artifact",
    "artifacts", "report", "reports", "output", "outputs", "log", "logs",
    "file", "files", "module", "modules", "function", "functions",
    "predicate", "parser", "handler", "endpoint", "api", "cli", "config",
    "fixture", "fixtures", "snapshot", "snapshots", "benchmark", "trace",
    "dump", "table", "index", "query", "bug", "bugs", "crash", "regression",
    "error", "errors", "warning", "warnings", "lint", "ci", "check",
    "checks", "doc", "docs", "readme", "changelog", "manifest", "workflow",
    "release", "tag", "image", "archive", "coverage", "proof",
})
_EN_PRE_NEGATION_TOKENS: frozenset[str] = frozenset({
    "no", "not", "never", "none", "nothing", "without", "still",
    "yet", "pending", "waiting", "haven", "hasn", "didn", "doesn",
    "don", "won", "isn", "aren", "wasn", "weren", "cannot", "can",
    "unable", "todo", "wip",
})
_EN_POST_NEGATION_TOKENS: frozenset[str] = frozenset({"not", "yet"})
_EN_STOPWORDS: frozenset[str] = frozenset({
    "the", "a", "an", "in", "on", "for", "of", "to", "is", "was", "were",
    "are", "been", "has", "have", "had", "be", "by", "with", "from", "at",
    "into", "this", "that", "it", "our", "my", "all",
})
_EN_STATUS_PREPOSITIONS: frozenset[str] = frozenset({
    "for", "on", "at", "in", "to", "of", "with", "into", "about", "from",
})
_EN_STATUS_PARTICIPLES: frozenset[str] = frozenset({"blocked", "paused", "deferred"})
_EN_AUXILIARY_WORDS: frozenset[str] = frozenset({"is", "was", "are", "were", "be", "been", "being"})
_EN_POST_PREDICATE_NEGATIONS: frozenset[str] = frozenset({
    "not", "never", "haven", "hasn", "didn", "doesn", "don", "won",
    "isn", "aren", "wasn", "weren", "cannot", "unable",
})

# Direct-target connectors and contiguous result-cluster gaps inside a single clause.
_DIRECT_TARGET_PREFIX_GAP_RE = re.compile(r"\A\s*(?::|の|で|は)?\s*\Z")
_DIRECT_TARGET_EXPLICIT_CONNECTOR_RE = re.compile(r"[:のでは]")
_DIRECT_TARGET_SUFFIX_PREP_RE = re.compile(r"\A\s+(?:in|for|on|of|at)\s+\Z")
_DIRECT_TARGET_BARE_GAP_RE = re.compile(r"\A\s*:?\s*\Z")
_CONTIGUOUS_EVIDENCE_GAP_RE = re.compile(r"\A\s*(?:[&+/・]|and|with)?\s*\Z")
_JP_PARTICLE_AFTER_ART_RE = re.compile(r"\A\s*(?:を|の|は|が|に|で)\s*")


@dataclass(frozen=True)
class ApprovedBoardScope:
    board_identity: str
    tenant: Optional[str] = None


@dataclass(frozen=True)
class TaskRow:
    id: str
    status: str
    assignee: Optional[str]
    tenant: Optional[str]
    current_run_id: Optional[int]
    claim_lock: Optional[str]
    worker_pid: Optional[int] = None
    scheduled_until: Optional[int] = None
    goal_mode: Any = False
    workflow_template_id: Optional[str] = None
    claim_expires_at: Optional[int] = None
    source: Optional[str] = None


@dataclass(frozen=True)
class RunRow:
    id: int
    task_id: str
    status: str
    profile: Optional[str]
    claim_lock: Optional[str]
    started_at: Optional[int]
    ended_at: Optional[int] = None
    outcome: Optional[str] = None
    worker_pid: Optional[int] = None
    started_at_ns: Optional[int] = None
    source: Optional[str] = None


@dataclass(frozen=True)
class CommentRow:
    id: int
    task_id: str
    author: str
    body: str
    created_at: int
    created_at_ns: Optional[int] = None


@dataclass(frozen=True)
class CardSnapshot:
    board_identity: str
    tenant: Optional[str]
    task: TaskRow
    runs: tuple[RunRow, ...]
    comments: tuple[CommentRow, ...] = ()
    unsatisfied_parents: tuple[str, ...] = ()
    board_archived: bool = False


@dataclass(frozen=True)
class EpisodeIdentity:
    board_identity: str
    tenant: Optional[str]
    task_id: str
    run_id: int
    run_started_at: int
    owner: str
    last_novel_progress_comment_id: int

    @property
    def key(self) -> str:
        # JSON array serialization avoids delimiter collisions and distinguishes None vs "".
        return json.dumps(
            [
                self.board_identity,
                self.tenant,
                self.task_id,
                self.run_id,
                self.run_started_at,
                self.owner,
                self.last_novel_progress_comment_id,
            ],
            separators=(",", ":"),
            ensure_ascii=False,
        )


@dataclass(frozen=True)
class CardDecision:
    eligible: bool
    reason: str
    episode: Optional[EpisodeIdentity] = None
    anchor_ts: Optional[int] = None
    quiet_seconds: Optional[float] = None
    wait_kind: Optional[str] = None


def _ineligible(
    reason: str,
    *,
    anchor_ts: Optional[int] = None,
    quiet_seconds: Optional[float] = None,
    wait_kind: Optional[str] = None,
) -> CardDecision:
    return CardDecision(
        eligible=False,
        reason=reason,
        episode=None,
        anchor_ts=anchor_ts,
        quiet_seconds=quiet_seconds,
        wait_kind=wait_kind,
    )


def _is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_finite_number(value: Any) -> bool:
    # Guard float conversion inside math.isfinite against huge ints (e.g. 10**400 -> OverflowError).
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:
        return False


def _is_safe_int_for_str(value: int) -> bool:
    # Guard against integers exceeding Python's int_max_str_digits limit without mutating global limits.
    try:
        str(value)
    except ValueError:
        return False
    return True


def _parse_run_marker_id(digits: str) -> Optional[int]:
    # Preserve existing int() parsing for numeric run spellings while failing closed on oversized markers.
    try:
        return int(digits)
    except ValueError:
        return None


def _has_disallowed_control_chars(text: str) -> bool:
    return any(ch == "\x00" or (not ch.isprintable() and ch not in "\r\n\t") for ch in text)


def _is_valid_clock(value: Any) -> bool:
    return _is_finite_number(value) and value > 0


def _is_valid_board_identity(value: Any) -> bool:
    return isinstance(value, str) and bool(_BOARD_IDENTITY_RE.match(value))


def _is_valid_tenant(value: Any) -> bool:
    if value is None:
        return True
    if not isinstance(value, str) or not value or value != value.strip():
        return False
    return not any(ch == "\x00" or not ch.isprintable() for ch in value)


def _is_valid_owner(value: Any) -> bool:
    return isinstance(value, str) and bool(_OWNER_RE.match(value))


def _is_valid_task_id(value: Any) -> bool:
    return isinstance(value, str) and bool(_TASK_ID_RE.match(value))


def _parse_bool_flag(value: Any) -> Optional[bool]:
    if isinstance(value, bool):
        return value
    if _is_strict_int(value) and value in (0, 1):
        return bool(value)
    return None


def _is_valid_ns_for_sec(ns: Any, sec: int) -> bool:
    if ns is None:
        return True
    return _is_strict_int(ns) and ns > 0 and (ns // 1_000_000_000) == sec


def _is_non_string_sequence(value: Any) -> bool:
    return isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray))


def _tokenize_alnum(text: str) -> list[str]:
    parts: list[str] = []
    current: list[str] = []
    for ch in text:
        cat = unicodedata.category(ch)
        if cat and cat[0] in ("L", "N"):
            current.append(ch)
        elif current:
            parts.append("".join(current))
            current.clear()
    if current:
        parts.append("".join(current))
    return parts


def _is_plausible_artifact_path(candidate: str) -> bool:
    # Exclude pure numeric dates/ratios (2026/01/01, 12/12) and 1-letter abbreviations (n/a, w/o).
    path_only = _LINE_COL_SUFFIX_RE.sub("", candidate)
    if not any("a" <= ch <= "z" for ch in path_only):
        return False
    segments = [seg for seg in path_only.split("/") if seg and seg not in (".", "..")]
    if not segments:
        return False
    return bool(_PATH_EXT_RE.search(segments[-1])) or any(len(seg) >= 2 for seg in segments)


def _protect_concrete_artifacts(text: str) -> tuple[str, list[tuple[str, str]]]:
    """Replace concrete artifact tokens with placeholders before metadata stripping."""
    artifacts: list[tuple[str, str]] = []

    def _store(kind: str, canonical: str) -> str:
        idx = len(artifacts)
        artifacts.append((kind, canonical))
        return f" \x01art{idx}\x01 "

    def _path_kind(candidate: str) -> str:
        return "path_loc" if _LINE_COL_SUFFIX_RE.search(candidate) else "path"

    work = _ARTIFACT_PATH_RE.sub(
        lambda m: _store(_path_kind(m.group(0)), m.group(0))
        if _is_plausible_artifact_path(m.group(0))
        else m.group(0),
        text,
    )
    work = _ARTIFACT_FILENAME_RE.sub(lambda m: _store(_path_kind(m.group(0)), m.group(0)), work)
    work = _ARTIFACT_DIGEST_RE.sub(lambda m: _store("digest", f"{m.group(1)}={m.group(2)}"), work)
    work = _ARTIFACT_COMMIT_RE.sub(lambda m: _store("commit", f"{m.group(1)}={m.group(2)}"), work)
    work = _ARTIFACT_EXIT_RE.sub(lambda m: _store("exit", f"{m.group(1)}={m.group(2)}"), work)
    work = _ARTIFACT_REF_RE.sub(lambda m: _store("ref", f"{m.group(1)}#{m.group(2)}"), work)
    work = _ARTIFACT_VERSION_RE.sub(lambda m: _store("version", f"{m.group(1)} {m.group(2)}"), work)
    return work, artifacts


def _mask_span(chars: list[str], start: int, end: int) -> None:
    for idx in range(start, end):
        chars[idx] = " "


def _tokenize_clause_with_artifacts(clause: str) -> list[str]:
    tokens: list[str] = []
    pos = 0
    for match in _ARTIFACT_PLACEHOLDER_RE.finditer(clause):
        if match.start() > pos:
            tokens.extend(_tokenize_alnum(clause[pos : match.start()]))
        tokens.append(match.group(0))
        pos = match.end()
    if pos < len(clause):
        tokens.extend(_tokenize_alnum(clause[pos:]))
    return tokens


def _artifact_index_of(token: str) -> Optional[int]:
    match = _ARTIFACT_PLACEHOLDER_RE.fullmatch(token)
    return int(match.group(1)) if match is not None else None


def _has_jp_negation_before(text: str, pos: int) -> bool:
    before = text[:pos].rstrip()
    return before.endswith(_JP_NEGATION_PREFIXES)


def _is_en_progressive_token(tok: str) -> bool:
    """Detect ASCII English -ing participles denoting ongoing activity rather than completed outcomes."""
    return (
        len(tok) >= 5
        and tok.isascii()
        and tok.isalpha()
        and tok.endswith("ing")
        and tok not in _EN_ARTIFACT_NOUNS
    )


def _leading_tokens_before_boundary(text: str, limit: int) -> list[str]:
    """Return up to `limit` tokens immediately before the end of `text`, stopping at any artifact boundary."""
    tokens = _tokenize_clause_with_artifacts(text)
    result: list[str] = []
    for tok in reversed(tokens):
        if _artifact_index_of(tok) is not None:
            break
        result.append(tok)
        if len(result) >= limit:
            break
    result.reverse()
    return result


def _trailing_tokens_before_boundary(text: str, limit: int) -> list[str]:
    """Return up to `limit` tokens immediately at the start of `text`, stopping at any artifact boundary."""
    tokens = _tokenize_clause_with_artifacts(text)
    result: list[str] = []
    for tok in tokens:
        if _artifact_index_of(tok) is not None:
            break
        result.append(tok)
        if len(result) >= limit:
            break
    return result


def _has_left_status_owner(
    clause: str,
    art_start: int,
    outcome_spans: Sequence[tuple[int, int]],
) -> bool:
    """Return True when preceding prose grammatically owns the artifact as status or negation."""
    # Limit left scan to text after the nearest preceding matched outcome (and any prior artifact).
    left_floor = 0
    for _, o_end in outcome_spans:
        if o_end <= art_start and o_end > left_floor:
            left_floor = o_end
    left_toks = _leading_tokens_before_boundary(clause[left_floor:art_start], 6)
    if left_toks:
        idx = len(left_toks) - 1
        while idx >= 0 and left_toks[idx] in _EN_STATUS_PREPOSITIONS:
            idx -= 1
        if idx >= 0:
            head = left_toks[idx]
            if (
                head in _EN_PRE_NEGATION_TOKENS
                or head in _EN_STATUS_PARTICIPLES
                or _is_en_progressive_token(head)
            ):
                return True
            if idx > 0 and left_toks[idx - 1] in _EN_PRE_NEGATION_TOKENS:
                return True
    return False


def _is_status_owned_artifact(
    clause: str,
    art_start: int,
    art_end: int,
    art_kind: str,
    outcome_spans: Sequence[tuple[int, int]],
) -> bool:
    """Return True when an unbound artifact is grammatically owned by non-outcome/status prose."""
    if _has_left_status_owner(clause, art_start, outcome_spans):
        return True

    # Limit right scan to text before the nearest following matched outcome.
    left_floor = 0
    for _, o_end in outcome_spans:
        if o_end <= art_start and o_end > left_floor:
            left_floor = o_end
    left_toks = _leading_tokens_before_boundary(clause[left_floor:art_start], 6)
    right_ceil = len(clause)
    for o_start, _ in outcome_spans:
        if o_start >= art_end and o_start < right_ceil:
            right_ceil = o_start
    right_slice = clause[art_end:right_ceil]

    # Japanese case particles (を/の/は/が/に/で) followed by non-outcome text own the artifact.
    jp_particle = _JP_PARTICLE_AFTER_ART_RE.match(right_slice)
    if jp_particle is not None:
        after_particle_pos = art_end + jp_particle.end()
        if not any(o_start == after_particle_pos for o_start, _ in outcome_spans):
            if right_slice[jp_particle.end() :].strip():
                return True

    # English post-negation or copula status predicate governing a target artifact (e.g.
    # 'report.json not generated yet' or 'PR #42 is pending'), without treating a trailing
    # subjectless status clause ('generated report.json still working on it',
    # 'sha256=... waiting for PR #42') as owning a preceding object or machine result.
    preceded_by_en_outcome_verb = bool(left_toks) and left_toks[-1] in _EN_OUTCOME_VERBS
    if art_kind in _TARGET_ARTIFACT_KINDS and not preceded_by_en_outcome_verb:
        right_toks = _trailing_tokens_before_boundary(right_slice, 4)
        idx = 0
        saw_aux = False
        while idx < len(right_toks) and right_toks[idx] in _EN_AUXILIARY_WORDS:
            saw_aux = True
            idx += 1
        if idx < len(right_toks):
            first_right = right_toks[idx]
            if first_right in _EN_POST_PREDICATE_NEGATIONS:
                return True
            if saw_aux and (
                first_right in _EN_PRE_NEGATION_TOKENS
                or first_right in _EN_STATUS_PARTICIPLES
                or _is_en_progressive_token(first_right)
            ):
                return True

    return False


def _attach_direct_targets(
    clause: str,
    targetable_items: list[tuple[int, int, str]],
    candidate_targets: list[tuple[int, int, int, str]],
    *,
    is_artifact_only_clause: bool,
) -> list[str]:
    """Attach only syntactically direct target artifacts to adjacent outcomes/machine-result clusters."""
    if not targetable_items:
        return []
    ordered_items = sorted(targetable_items, key=lambda item: (item[0], item[1]))
    item_targets: list[set[str]] = [set() for _ in ordered_items]

    for _, t_start, t_end, target_val in candidate_targets:
        # 1) Direct prefix target before an adjacent item or contiguous result cluster
        #    (e.g. 'src/app.py: テスト12件通過 exit=1', 'report.json テスト12件通過 sha256=...').
        first_right_idx: Optional[int] = None
        for idx, (i_start, _, _) in enumerate(ordered_items):
            if i_start >= t_end:
                first_right_idx = idx
                break
        if first_right_idx is not None:
            gap = clause[t_end : ordered_items[first_right_idx][0]]
            if "\x01" not in gap and _DIRECT_TARGET_PREFIX_GAP_RE.match(gap) is not None:
                has_explicit = _DIRECT_TARGET_EXPLICIT_CONNECTOR_RE.search(gap) is not None
                left_floor = 0
                for _, i_end, _ in ordered_items:
                    if i_end <= t_start and i_end > left_floor:
                        left_floor = i_end
                left_toks = _leading_tokens_before_boundary(clause[left_floor:t_start], 4)
                has_ascii_prose_before = any(tok.isascii() and tok.isalpha() for tok in left_toks)
                if has_explicit or not has_ascii_prose_before:
                    item_targets[first_right_idx].add(target_val)
                    # Scope across immediately contiguous sibling results so reordering stays canonical.
                    cur = first_right_idx
                    while cur + 1 < len(ordered_items):
                        between = clause[ordered_items[cur][1] : ordered_items[cur + 1][0]]
                        if "\x01" in between or _CONTIGUOUS_EVIDENCE_GAP_RE.match(between) is None:
                            break
                        item_targets[cur + 1].add(target_val)
                        cur += 1
                    continue

        # 2) Direct suffix target via explicit preposition ('12 tests passed in src/app.py')
        #    or bare trailing target in an artifact-only clause ('sha256=aaaa1111 report.json').
        last_left_idx: Optional[int] = None
        for idx, (_, i_end, _) in enumerate(ordered_items):
            if i_end <= t_start:
                last_left_idx = idx
        if last_left_idx is not None:
            gap = clause[ordered_items[last_left_idx][1] : t_start]
            if "\x01" not in gap:
                is_prep_suffix = _DIRECT_TARGET_SUFFIX_PREP_RE.match(gap) is not None
                is_bare_artifact_only_suffix = (
                    is_artifact_only_clause
                    and _DIRECT_TARGET_BARE_GAP_RE.match(gap) is not None
                    and not clause[t_end:].strip()
                )
                if is_prep_suffix or is_bare_artifact_only_suffix:
                    item_targets[last_left_idx].add(target_val)
                    cur = last_left_idx
                    while cur > 0 and not item_targets[cur - 1]:
                        between = clause[ordered_items[cur - 1][1] : ordered_items[cur][0]]
                        if "\x01" in between or _CONTIGUOUS_EVIDENCE_GAP_RE.match(between) is None:
                            break
                        item_targets[cur - 1].add(target_val)
                        cur -= 1

    rendered: list[str] = []
    for (_, _, base_unit), targets in zip(ordered_items, item_targets):
        if targets:
            rendered.append(f"{base_unit}@{','.join(sorted(targets))}")
        else:
            rendered.append(base_unit)
    return rendered


def _extract_clause_units(
    clause: str,
    protected_artifacts: list[tuple[str, str]],
) -> list[str]:
    """Extract canonical positive bounded evidence units from one clause."""
    direct_units: list[str] = []
    locator_units: list[str] = []
    targetable_items: list[tuple[int, int, str]] = []
    bound_art_indices: set[int] = set()
    outcome_spans: list[tuple[int, int]] = []

    art_matches = [
        (int(m.group(1)), m.start(), m.end())
        for m in _ARTIFACT_PLACEHOLDER_RE.finditer(clause)
    ]
    art_starts = {art_idx: a_start for art_idx, a_start, _ in art_matches}
    raw_toks = _tokenize_clause_with_artifacts(clause)
    is_artifact_only_clause = bool(raw_toks) and all(_artifact_index_of(t) is not None for t in raw_toks)

    jp_chars = list(clause)

    # Family 1a: Japanese quantified completed outcomes (partial counts without outcome words never match).
    for match in _JP_QUANTIFIED_OUTCOME_RE.finditer("".join(jp_chars)):
        if _has_jp_negation_before(clause, match.start()):
            continue
        trailing_after_match = clause[match.end() :]
        trailing_after_outcome = clause[match.end("outcome") :]
        if (
            _JP_NEGATION_OR_INPROGRESS_SUFFIX_RE.match(trailing_after_match) is not None
            or _JP_NEGATION_OR_INPROGRESS_SUFFIX_RE.match(trailing_after_outcome) is not None
        ):
            continue
        subject = match.group("subject") or ""
        count = match.group("count")
        unit = match.group("unit")
        outcome = match.group("outcome")
        targetable_items.append((match.start(), match.end(), f"jp_qty:{subject}:{count}{unit}:{outcome}"))
        outcome_spans.append((match.start(), match.end()))
        _mask_span(jp_chars, match.start(), match.end())

    # Family 1b: English quantified completed outcomes; run before artifact-binding passes so
    # outcome_spans bounds left-status scans and sibling machine results stay independent.
    en_chars = list(clause)
    for match in _EN_QUANTIFIED_OUTCOME_RE.finditer(clause):
        pre_tokens = _leading_tokens_before_boundary(clause[: match.start()], 3)
        if any(tok in _EN_PRE_NEGATION_TOKENS for tok in pre_tokens):
            continue
        post_tokens = _trailing_tokens_before_boundary(clause[match.end() :], 2)
        if any(tok in _EN_POST_NEGATION_TOKENS for tok in post_tokens):
            continue
        if match.group("cnt1") is not None:
            cnt = re.sub(r"\s+", "", match.group("cnt1"))
            base_unit = f"en_qty:{cnt}:{match.group('noun1')}:{match.group('verb1')}"
        elif match.group("cnt2") is not None:
            cnt = re.sub(r"\s+", "", match.group("cnt2"))
            base_unit = f"en_qty:{cnt}:{match.group('verb2')}"
        else:
            base_unit = f"en_qty:{match.group('key3')}={match.group('cnt3')}"
        targetable_items.append((match.start(), match.end(), base_unit))
        outcome_spans.append((match.start(), match.end()))
        _mask_span(en_chars, match.start(), match.end())

    def _extract_jp_art_outcomes(allowed_kinds: frozenset[str]) -> None:
        # Filter out status-owned and disallowed artifact kinds before masking so a preceding
        # machine result or status reference never steals a Japanese verb from its true target.
        for pattern in (_JP_ART_BEFORE_OUTCOME_RE, _JP_ART_AFTER_OUTCOME_RE):
            for match in pattern.finditer("".join(jp_chars)):
                art_idx = _artifact_index_of(match.group("art"))
                assert art_idx is not None
                if art_idx in bound_art_indices:
                    continue
                if protected_artifacts[art_idx][0] not in allowed_kinds:
                    continue
                if _has_left_status_owner(clause, art_starts[art_idx], outcome_spans):
                    continue
                if _has_jp_negation_before(clause, match.start()):
                    continue
                verb_end = match.end("res") if match.group("res") else match.end("verb")
                trailing_after_match = clause[match.end() :]
                trailing_after_verb = clause[verb_end:]
                if (
                    _JP_NEGATION_OR_INPROGRESS_SUFFIX_RE.match(trailing_after_match) is not None
                    or _JP_NEGATION_OR_INPROGRESS_SUFFIX_RE.match(trailing_after_verb) is not None
                ):
                    continue
                verb = match.group("verb") + (match.group("res") or "")
                direct_units.append(f"jp_art:{verb}:{protected_artifacts[art_idx][1]}")
                bound_art_indices.add(art_idx)
                outcome_spans.append((match.start(), match.end()))
                _mask_span(jp_chars, match.start(), match.end())

    # Family 3a (pass 1): Bind Japanese completed outcomes to non-status target artifacts first.
    _extract_jp_art_outcomes(_TARGET_ARTIFACT_KINDS)

    # Family 3b: Japanese completed action / result clauses over non-chatty concrete targets.
    for pattern, is_action in ((_JP_ACTION_OUTCOME_RE, True), (_JP_RESULT_OUTCOME_RE, False)):
        if not is_action:
            # Bind direct file:line[:col] locators after concrete-noun JP actions so independent
            # nouns stay intact, and before standalone JP results so completion suffixes such as
            # '修正完了'/'検証完了'/'修正済み' are not split/masked ahead of locator binding or
            # stolen by sibling digests/commits in pass 2.
            _extract_jp_art_outcomes(frozenset({"path_loc"}))
        for match in pattern.finditer("".join(jp_chars)):
            prefix = match.group("prefix")
            if prefix in _JP_CHATTY_PREFIXES:
                continue
            if prefix.endswith(_JP_NEGATION_PREFIXES) or prefix.startswith("まだ"):
                continue
            if _has_jp_negation_before(clause, match.start()):
                continue
            if not any(unicodedata.category(ch).startswith("L") for ch in prefix):
                continue
            trailing_after_match = clause[match.end() :]
            if _JP_NEGATION_OR_INPROGRESS_SUFFIX_RE.match(trailing_after_match) is not None:
                continue
            if is_action:
                verb_end = match.end("res") if match.group("res") else match.end("verb")
                if _JP_NEGATION_OR_INPROGRESS_SUFFIX_RE.match(clause[verb_end:]) is not None:
                    continue
                action = match.group("verb") + (match.group("res") or "")
                targetable_items.append((match.start(), match.end(), f"jp_act:{prefix}:{action}"))
            else:
                targetable_items.append((match.start(), match.end(), f"jp_res:{prefix}:{match.group('res')}"))
            outcome_spans.append((match.start(), match.end()))
            _mask_span(jp_chars, match.start(), match.end())

    # Family 3a (pass 2): Allow remaining unmatched Japanese verbs to bind non-exit standalone
    # artifacts (locators/digests/commits) only after direct targets and standalone JP results.
    _extract_jp_art_outcomes(_BINDABLE_STANDALONE_ARTIFACT_KINDS)

    # Identify unbound artifacts owned by status/in-progress/negated prose so they never attach to outcomes.
    status_owned_art_indices: set[int] = {
        art_idx
        for art_idx, a_start, a_end in art_matches
        if art_idx not in bound_art_indices
        and _is_status_owned_artifact(
            clause,
            a_start,
            a_end,
            protected_artifacts[art_idx][0],
            outcome_spans,
        )
    }

    # Family 2: English completed outcome verb paired with a nearby non-status artifact or concrete noun.
    en_toks = _tokenize_clause_with_artifacts("".join(en_chars))

    def _find_en_artifact_pos(verb_pos: int, allowed_kinds: frozenset[str]) -> Optional[int]:
        for indices in (
            range(verb_pos + 1, min(len(en_toks), verb_pos + 5)),
            range(verb_pos - 1, max(-1, verb_pos - 5), -1),
        ):
            for j in indices:
                if en_toks[j] in _EN_PRE_NEGATION_TOKENS or en_toks[j] in _EN_OUTCOME_VERBS:
                    break
                cand_idx = _artifact_index_of(en_toks[j])
                if cand_idx is not None:
                    if (
                        cand_idx in bound_art_indices
                        or cand_idx in status_owned_art_indices
                        or protected_artifacts[cand_idx][0] not in allowed_kinds
                    ):
                        break
                    return j
        return None

    for i, tok in enumerate(en_toks):
        if tok not in _EN_OUTCOME_VERBS:
            continue
        # Scan backwards up to 4 tokens, stopping at any artifact or other outcome verb boundary.
        negated_before = False
        for prev in reversed(en_toks[max(0, i - 4) : i]):
            if _artifact_index_of(prev) is not None or prev in _EN_OUTCOME_VERBS:
                break
            if prev in _EN_PRE_NEGATION_TOKENS:
                negated_before = True
                break
        if negated_before:
            continue

        # Prefer pairing with a concrete non-status target artifact before nouns or standalone records
        # so trailing digests/commits/locators never steal a verb from its true target.
        paired_art_pos = _find_en_artifact_pos(i, _TARGET_ARTIFACT_KINDS)
        if paired_art_pos is not None:
            span_end = max(i, paired_art_pos) + 1
            if any(nxt in _EN_POST_NEGATION_TOKENS for nxt in en_toks[span_end : span_end + 2]):
                continue
            art_idx = _artifact_index_of(en_toks[paired_art_pos])
            assert art_idx is not None
            lo, hi = min(i, paired_art_pos), max(i, paired_art_pos)
            mid_mods = [
                t for t in en_toks[lo + 1 : hi]
                if t not in _EN_STOPWORDS and _artifact_index_of(t) is None
            ]
            mod_part = f":{'_'.join(mid_mods)}" if mid_mods else ""
            direct_units.append(f"en:{tok}{mod_part}:{protected_artifacts[art_idx][1]}")
            bound_art_indices.add(art_idx)
            continue

        # Otherwise require a nearby concrete artifact noun (e.g. 'fixed parser bug', 'verified diff')
        # so sibling machine records stay independent and order-invariant.
        paired_noun_pos: Optional[int] = None
        for j in range(i + 1, min(len(en_toks), i + 4)):
            if en_toks[j] in _EN_PRE_NEGATION_TOKENS or en_toks[j] in _EN_OUTCOME_VERBS:
                break
            if en_toks[j] in _EN_ARTIFACT_NOUNS:
                paired_noun_pos = j
                break
        if paired_noun_pos is None:
            for j in range(i - 1, max(-1, i - 4), -1):
                if en_toks[j] in _EN_PRE_NEGATION_TOKENS or en_toks[j] in _EN_OUTCOME_VERBS:
                    break
                if en_toks[j] in _EN_ARTIFACT_NOUNS:
                    paired_noun_pos = j
                    break

        if paired_noun_pos is not None:
            span_end = max(i, paired_noun_pos) + 1
            if any(nxt in _EN_POST_NEGATION_TOKENS for nxt in en_toks[span_end : span_end + 2]):
                continue
            target_parts: list[str] = []
            if (
                paired_noun_pos > 0
                and paired_noun_pos - 1 != i
                and en_toks[paired_noun_pos - 1] not in _EN_STOPWORDS
                and en_toks[paired_noun_pos - 1] not in _EN_OUTCOME_VERBS
                and en_toks[paired_noun_pos - 1] not in _EN_PRE_NEGATION_TOKENS
                and _artifact_index_of(en_toks[paired_noun_pos - 1]) is None
            ):
                target_parts.append(en_toks[paired_noun_pos - 1])
            target_parts.append(en_toks[paired_noun_pos])
            direct_units.append(f"en:{tok}:{'_'.join(target_parts)}")
            continue

        # Fallback: pair an otherwise unmatched English verb with a non-exit standalone artifact.
        paired_standalone_pos = _find_en_artifact_pos(i, _BINDABLE_STANDALONE_ARTIFACT_KINDS)
        if paired_standalone_pos is not None:
            span_end = max(i, paired_standalone_pos) + 1
            if any(nxt in _EN_POST_NEGATION_TOKENS for nxt in en_toks[span_end : span_end + 2]):
                continue
            art_idx = _artifact_index_of(en_toks[paired_standalone_pos])
            assert art_idx is not None
            lo, hi = min(i, paired_standalone_pos), max(i, paired_standalone_pos)
            mid_mods = [
                t for t in en_toks[lo + 1 : hi]
                if t not in _EN_STOPWORDS and _artifact_index_of(t) is None
            ]
            mod_part = f":{'_'.join(mid_mods)}" if mid_mods else ""
            direct_units.append(f"en:{tok}{mod_part}:{protected_artifacts[art_idx][1]}")
            bound_art_indices.add(art_idx)

    # Family 4: Independent machine-evidence/locator records (when clause has no prose words,
    # or alongside any positive evidence unit without being consumed by sibling outcomes).
    has_positive_unit = bool(direct_units or targetable_items)
    if is_artifact_only_clause or has_positive_unit:
        for art_idx, a_start, a_end in art_matches:
            if art_idx in bound_art_indices or art_idx in status_owned_art_indices:
                continue
            kind, val = protected_artifacts[art_idx]
            if kind not in _STANDALONE_ARTIFACT_KINDS:
                continue
            if kind == "path_loc":
                locator_units.append(f"loc:{val}")
            else:
                targetable_items.append((a_start, a_end, f"art:{val}"))

    candidate_targets = [
        (art_idx, a_start, a_end, protected_artifacts[art_idx][1])
        for art_idx, a_start, a_end in art_matches
        if art_idx not in bound_art_indices
        and art_idx not in status_owned_art_indices
        and protected_artifacts[art_idx][0] in _TARGET_ARTIFACT_KINDS
    ]
    targeted_units = _attach_direct_targets(
        clause,
        targetable_items,
        candidate_targets,
        is_artifact_only_clause=is_artifact_only_clause,
    )

    return direct_units + targeted_units + locator_units


def normalize_progress_evidence(text: str) -> Optional[str]:
    """Return canonical NFKC/casefold dedup key built strictly from bounded positive evidence units, else None."""
    if not isinstance(text, str):
        return None
    if _has_disallowed_control_chars(text):
        return None
    stripped = text.strip()
    if not stripped:
        return None
    normalized = unicodedata.normalize("NFKC", stripped).casefold()
    # Reject progress payloads mixing any control marker anywhere without granting control authority.
    if any(prefix in normalized for prefix in _NESTED_CONTROL_PREFIXES):
        return None

    # Protect artifact paths/locators/digests BEFORE stripping timestamps and chatter metadata.
    work, protected_artifacts = _protect_concrete_artifacts(normalized)
    for pattern in _TIMESTAMP_PATTERNS:
        work = pattern.sub(" ", work)
    for pattern in _METADATA_PATTERNS:
        work = pattern.sub(" ", work)

    extracted_units: list[str] = []
    for clause in _CLAUSE_SPLIT_RE.split(work):
        if clause.strip():
            extracted_units.extend(_extract_clause_units(clause, protected_artifacts))

    if not extracted_units:
        return None
    return " | ".join(sorted(set(extracted_units)))


def _validate_approved_scopes(
    approved_scopes: Iterable[ApprovedBoardScope],
) -> Optional[frozenset[ApprovedBoardScope]]:
    if (
        approved_scopes is None
        or isinstance(approved_scopes, (str, bytes, bytearray, Mapping))
        or not isinstance(approved_scopes, Iterable)
    ):
        return None
    validated: set[ApprovedBoardScope] = set()
    for scope in approved_scopes:
        if not isinstance(scope, ApprovedBoardScope):
            return None
        if not _is_valid_board_identity(scope.board_identity):
            return None
        if not _is_valid_tenant(scope.tenant):
            return None
        validated.add(scope)
    if not validated:
        return None
    return frozenset(validated)


def _validate_snapshot_structure(snapshot: Any) -> Optional[str]:
    if not isinstance(snapshot, CardSnapshot):
        return "malformed_snapshot"
    if not _is_valid_board_identity(snapshot.board_identity):
        return "malformed_snapshot"
    if not _is_valid_tenant(snapshot.tenant):
        return "malformed_snapshot"
    if not isinstance(snapshot.board_archived, bool):
        return "malformed_snapshot"

    task = snapshot.task
    if not isinstance(task, TaskRow):
        return "malformed_snapshot"
    if not _is_valid_task_id(task.id):
        return "malformed_snapshot"
    if not isinstance(task.status, str) or not task.status:
        return "malformed_snapshot"
    if not _is_valid_owner(task.assignee):
        return "malformed_snapshot"
    if not _is_valid_tenant(task.tenant):
        return "malformed_snapshot"
    if (
        not _is_strict_int(task.current_run_id)
        or task.current_run_id <= 0
        or not _is_safe_int_for_str(task.current_run_id)
    ):
        return "malformed_snapshot"
    if task.claim_lock is not None and not isinstance(task.claim_lock, str):
        return "malformed_snapshot"
    if task.worker_pid is not None and (not _is_strict_int(task.worker_pid) or task.worker_pid <= 0):
        return "malformed_snapshot"
    if task.scheduled_until is not None and (
        not _is_strict_int(task.scheduled_until)
        or task.scheduled_until <= 0
        or not _is_finite_number(task.scheduled_until)
    ):
        return "malformed_snapshot"
    if _parse_bool_flag(task.goal_mode) is None:
        return "malformed_snapshot"
    if task.workflow_template_id is not None and (
        not isinstance(task.workflow_template_id, str) or not task.workflow_template_id.strip()
    ):
        return "malformed_snapshot"
    if task.claim_expires_at is not None and not _is_finite_number(task.claim_expires_at):
        return "malformed_snapshot"
    if task.source is not None and not isinstance(task.source, str):
        return "malformed_snapshot"

    if not _is_non_string_sequence(snapshot.unsatisfied_parents):
        return "malformed_snapshot"
    for parent_id in snapshot.unsatisfied_parents:
        if not _is_valid_task_id(parent_id):
            return "malformed_snapshot"

    if not _is_non_string_sequence(snapshot.runs) or len(snapshot.runs) == 0:
        return "malformed_snapshot"
    seen_run_ids: set[int] = set()
    for run in snapshot.runs:
        if not isinstance(run, RunRow):
            return "malformed_snapshot"
        if (
            not _is_strict_int(run.id)
            or run.id <= 0
            or not _is_safe_int_for_str(run.id)
            or run.id in seen_run_ids
        ):
            return "malformed_snapshot"
        seen_run_ids.add(run.id)
        if run.task_id != task.id:
            return "malformed_snapshot"
        if not isinstance(run.status, str) or not run.status:
            return "malformed_snapshot"
        if run.profile is not None and not _is_valid_owner(run.profile):
            return "malformed_snapshot"
        if run.claim_lock is not None and not isinstance(run.claim_lock, str):
            return "malformed_snapshot"
        if (
            not _is_strict_int(run.started_at)
            or run.started_at <= 0
            or not _is_finite_number(run.started_at)
        ):
            return "malformed_snapshot"
        if not _is_valid_ns_for_sec(run.started_at_ns, run.started_at):
            return "malformed_snapshot"
        if run.ended_at is not None:
            if (
                not _is_strict_int(run.ended_at)
                or run.ended_at <= 0
                or not _is_finite_number(run.ended_at)
                or run.ended_at < run.started_at
            ):
                return "malformed_snapshot"
        if run.outcome is not None and (not isinstance(run.outcome, str) or not run.outcome.strip()):
            return "malformed_snapshot"
        if run.worker_pid is not None and (not _is_strict_int(run.worker_pid) or run.worker_pid <= 0):
            return "malformed_snapshot"
        if run.source is not None and not isinstance(run.source, str):
            return "malformed_snapshot"

    if not _is_non_string_sequence(snapshot.comments):
        return "malformed_snapshot"
    for comment in snapshot.comments:
        if not isinstance(comment, CommentRow):
            return "malformed_snapshot"
        if (
            not _is_strict_int(comment.id)
            or comment.id <= 0
            or not _is_safe_int_for_str(comment.id)
        ):
            return "malformed_snapshot"
        if comment.task_id != task.id:
            return "malformed_snapshot"
        if not isinstance(comment.author, str) or not isinstance(comment.body, str):
            return "malformed_snapshot"
        if (
            not _is_strict_int(comment.created_at)
            or comment.created_at <= 0
            or not _is_finite_number(comment.created_at)
        ):
            return "malformed_snapshot"
        if not _is_valid_ns_for_sec(comment.created_at_ns, comment.created_at):
            return "malformed_snapshot"

    return None


def _classify_comment_timing(
    comment: CommentRow,
    *,
    run_started_at: int,
    run_started_at_ns: Optional[int],
    proven_post_start_seen: bool,
) -> str:
    if comment.created_at < run_started_at:
        return "pre_start"
    if comment.created_at > run_started_at:
        return "post_start"
    # Same-start-second boundary: require explicit ordering proof to treat as post-start.
    if run_started_at_ns is not None and comment.created_at_ns is not None:
        if comment.created_at_ns < run_started_at_ns:
            return "pre_start"
        if comment.created_at_ns > run_started_at_ns:
            return "post_start"
    if proven_post_start_seen:
        return "post_start"
    return "same_start_ambiguous"


def evaluate_card_predicate(
    snapshot: CardSnapshot,
    *,
    now_ts: int | float,
    approved_scopes: Iterable[ApprovedBoardScope],
) -> CardDecision:
    """Evaluate pure manual-run staleness eligibility from trusted snapshot rows and explicit clock."""
    if not _is_valid_clock(now_ts):
        return _ineligible("invalid_clock")

    valid_scopes = _validate_approved_scopes(approved_scopes)
    if valid_scopes is None:
        return _ineligible("malformed_approved_scopes")

    structural_error = _validate_snapshot_structure(snapshot)
    if structural_error is not None:
        return _ineligible(structural_error)

    if snapshot.board_archived:
        return _ineligible("board_archived")

    if ApprovedBoardScope(snapshot.board_identity, snapshot.tenant) not in valid_scopes:
        return _ineligible("unapproved_board_or_tenant")

    task = snapshot.task
    if task.tenant != snapshot.tenant:
        return _ineligible("tenant_mismatch")

    owner = task.assignee
    assert owner is not None
    expected_lock = f"manual:{owner}"

    if task.status != "running":
        return _ineligible("task_not_running")
    if task.claim_lock != expected_lock:
        return _ineligible("claim_lock_mismatch")
    if task.worker_pid is not None:
        return _ineligible("worker_pid_present")
    if task.scheduled_until is not None:
        return _ineligible("task_scheduled")
    if _parse_bool_flag(task.goal_mode):
        return _ineligible("goal_mode_enabled")
    if task.workflow_template_id is not None:
        return _ineligible("workflow_managed")
    if len(snapshot.unsatisfied_parents) > 0:
        return _ineligible("unsatisfied_parents")

    # Enforce sole open matching running run; cleanly closed historical runs are permitted.
    open_runs = [
        run
        for run in snapshot.runs
        if run.status == "running" or run.ended_at is None or run.outcome is None
    ]
    if len(open_runs) > 1:
        return _ineligible("multiple_open_runs")
    if len(open_runs) == 0:
        if any(run.id == task.current_run_id for run in snapshot.runs):
            return _ineligible("run_ended_or_outcome")
        return _ineligible("current_run_mismatch")

    run = open_runs[0]
    if run.id != task.current_run_id:
        return _ineligible("current_run_mismatch")
    if run.ended_at is not None or run.outcome is not None:
        return _ineligible("run_ended_or_outcome")
    if run.status != "running":
        return _ineligible("run_not_running")
    if run.worker_pid is not None:
        return _ineligible("worker_pid_present")
    if run.profile != owner:
        return _ineligible("run_profile_mismatch")
    if run.claim_lock != expected_lock:
        return _ineligible("claim_lock_mismatch")

    assert run.started_at is not None
    if run.started_at > now_ts:
        return _ineligible("clock_before_run_start")

    # Verify comment ordering and clock consistency, then reconstruct run state without a watermark.
    prev_id: Optional[int] = None
    prev_ts: Optional[int] = None
    prev_ns: Optional[int] = None
    proven_post_start_seen = False

    latest_progress_at = 0
    last_novel_progress_comment_id = 0
    waiting = False
    wait_kind: Optional[str] = None
    seen_evidence: set[str] = set()

    for comment in snapshot.comments:
        if prev_id is not None and comment.id <= prev_id:
            return _ineligible("comments_not_ordered")
        if prev_ts is not None and comment.created_at < prev_ts:
            return _ineligible("comments_timestamp_out_of_order")
        if prev_ns is not None and comment.created_at_ns is not None and comment.created_at_ns < prev_ns:
            return _ineligible("comments_timestamp_out_of_order")
        if comment.created_at > now_ts:
            return _ineligible("clock_before_comment")

        prev_id = comment.id
        prev_ts = comment.created_at
        if comment.created_at_ns is not None:
            prev_ns = comment.created_at_ns

        timing = _classify_comment_timing(
            comment,
            run_started_at=run.started_at,
            run_started_at_ns=run.started_at_ns,
            proven_post_start_seen=proven_post_start_seen,
        )
        if timing == "post_start":
            proven_post_start_seen = True
        elif timing == "pre_start":
            continue

        if comment.author != owner:
            continue

        body = comment.body.strip()
        if not body:
            continue

        wait_match = _WAIT_MARKER_RE.match(body)
        if wait_match is not None:
            marker_run_id = _parse_run_marker_id(wait_match.group(1))
            if marker_run_id is None:
                return _ineligible("malformed_run_marker")
            if marker_run_id == run.id:
                waiting = True
                wait_kind = wait_match.group(2) if timing == "post_start" else "ambiguous_hold"
            continue

        if body.casefold().startswith("[manual-wait"):
            prefix_match = _WAIT_RUN_PREFIX_RE.match(body)
            if prefix_match is None:
                waiting = True
                wait_kind = "ambiguous_hold"
            else:
                marker_run_id = _parse_run_marker_id(prefix_match.group(1))
                if marker_run_id is None:
                    return _ineligible("malformed_run_marker")
                # Suppress conservatively unless explicitly scoped to a different run ID.
                if marker_run_id == run.id:
                    waiting = True
                    wait_kind = "ambiguous_hold"
            continue

        release_match = _RELEASE_MARKER_RE.match(body)
        if release_match is not None:
            marker_run_id = _parse_run_marker_id(release_match.group(1))
            if marker_run_id is None:
                return _ineligible("malformed_run_marker")
            if marker_run_id == run.id:
                note = release_match.group(2) or ""
                if _has_disallowed_control_chars(comment.body):
                    # Reject control-character releases so corrupted comments cannot clear a wait.
                    continue
                if "[manual-wait" in unicodedata.normalize("NFKC", note).casefold():
                    # Conflicting nested wait in a release never clears wait and fails closed.
                    waiting = True
                    wait_kind = wait_kind or "ambiguous_hold"
                    continue
                # Release never counts as progress/rearm; unproved same-second release cannot clear wait.
                if timing == "post_start":
                    waiting = False
                    wait_kind = None
            continue

        progress_match = _PROGRESS_MARKER_RE.match(body)
        if progress_match is not None:
            marker_run_id = _parse_run_marker_id(progress_match.group(1))
            if marker_run_id is None:
                return _ineligible("malformed_run_marker")
            if marker_run_id == run.id and timing == "post_start":
                evidence_key = normalize_progress_evidence(progress_match.group(2))
                if evidence_key is not None and evidence_key not in seen_evidence:
                    seen_evidence.add(evidence_key)
                    if comment.created_at > latest_progress_at:
                        latest_progress_at = comment.created_at
                    last_novel_progress_comment_id = comment.id
            continue

    anchor_ts = max(run.started_at, latest_progress_at)
    try:
        quiet_seconds = float(now_ts - anchor_ts)
    except OverflowError:
        return _ineligible("invalid_clock")
    if not math.isfinite(quiet_seconds):
        return _ineligible("invalid_clock")

    if waiting:
        effective_wait = wait_kind or "ambiguous_hold"
        return _ineligible(
            f"waiting_{effective_wait}",
            anchor_ts=anchor_ts,
            quiet_seconds=quiet_seconds,
            wait_kind=effective_wait,
        )

    if quiet_seconds < STALE_THRESHOLD_SECONDS:
        return _ineligible(
            "healthy_within_threshold",
            anchor_ts=anchor_ts,
            quiet_seconds=quiet_seconds,
            wait_kind=None,
        )

    episode = EpisodeIdentity(
        board_identity=snapshot.board_identity,
        tenant=snapshot.tenant,
        task_id=task.id,
        run_id=run.id,
        run_started_at=run.started_at,
        owner=owner,
        last_novel_progress_comment_id=last_novel_progress_comment_id,
    )
    return CardDecision(
        eligible=True,
        reason="eligible_stale",
        episode=episode,
        anchor_ts=anchor_ts,
        quiet_seconds=quiet_seconds,
        wait_kind=None,
    )
