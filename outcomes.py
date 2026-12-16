"""Successor outcome receipts and receipt-fed (Cursor) usage for the observatory.

The Obsidian Agent runtime appends deterministic, idempotent receipts
(``outcome-receipts-v1``) to a configured evidence root. This adapter reads
only those configured roots with transactional per-file cursors, keeps every
event once by its stable id, stores exact environment/client/native identity
privately, and derives a public ``outcomes`` dataset of counts and enums. It
never crawls repositories, never runs commands, and is independent of the
retired suite's ``ingest_loop_snapshot`` (which cannot erase these tables).

Receipt records of kind ``usage.observed`` whose vendor is ``cursor`` become
usage observations: Cursor CLI has no transcript parser here, so the runtime's
native usage report is the supported source, with coverage stated as such.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import itertools
import json
import re
import sqlite3
from pathlib import Path
from typing import Any

import usage
import execution_timing

RECEIPT_INTERFACE = "outcome-receipts-v1"
PRODUCER_RE = re.compile(r"[a-z][a-z0-9_-]{1,39}")
LINKAGES = {"exact", "correlated", "unattributed"}
KINDS = {
    "outcome.started", "phase.changed", "question.opened", "question.answered", "result.produced",
    "check.result", "publication.result", "update.result", "outcome.disposition", "usage.observed", "session.bound",
    "review.recorded", "feedback.recorded", "tool.observed", "human.intervention",
    "forecast.admitted", "forecast.observed",
}
RECEIPT_VENDORS = {"anthropic", "openai", "cursor"}
ENVIRONMENTS = {"personal", "work"}
# Result status words. The current producer reports a passing check or an applied update as
# ``succeeded``; ``pending`` and ``not-required`` are neither a pass nor a failure.
CHECKS_PASSED = {"passed", "ok", "green", "succeeded"}
CHECKS_FAILED = {"failed", "red"}
UPDATES_APPLIED = {"applied", "ok", "done", "succeeded"}
UPDATES_FAILED = {"failed", "parked", "unknown"}
MAX_LINE_BYTES = 65536
# Optional restricted lineage/provenance metadata (DS15 producer contribution). A malformed optional
# value is dropped (unknown) rather than rejecting a receipt that earlier adapters already accepted.
LINEAGE_IDENTIFIERS = ("feature_id", "milestone_outcome_id", "parent_intent_id", "supersedes_outcome_id", "research_outcome_id")
LINEAGE_FIELDS = LINEAGE_IDENTIFIERS + ("scope_revision", "actor_origin")
ACTOR_ORIGINS = {"human-authenticated", "coordinator", "watcher", "agent", "unknown"}
IDENTIFIER_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
LINEAGE_BACKFILL_KEY = "receipt_lineage_v1:"
DIGEST_RE = re.compile(r"[0-9a-f]{64}")
# AT02 optional request-lineage and evidence metadata (outcome-receipts-v1, every non-forecast kind). Each value is a
# documented enum, a 64-hex digest or a bounded opaque identifier; a missing or invalid value is dropped (unknown) and
# never rejects a receipt. No map, list or prose crosses. workflow_kind (AT03) is defined below.
EVIDENCE_IDENTIFIERS = ("parent_outcome_id", "effect_id", "effect_kind", "result_version", "stopped_interval_id",
                        "upstream_outcome_id", "upstream_result_version", "use_id")
EVIDENCE_DIGESTS = ("destination_digest",)
EVIDENCE_ENUMS = {
    "child_kind": frozenset({"delegated", "fork", "unknown"}),
    "request_origin": frozenset({"manual", "automation", "scheduled-promotion", "unknown"}),
    "channel": frozenset({"text", "voice", "dictation", "mobile", "handoff", "unknown"}),
    "intervention_category": frozenset({"correction", "repeated-explanation", "manual-transfer", "intervention", "stop", "resume", "unknown"}),
    "observed_use": frozenset({"used", "not-used", "unknown"}),
    "benefit": frozenset({"stated", "not-stated", "unknown"}),
}
EVIDENCE_FIELDS = EVIDENCE_IDENTIFIERS + EVIDENCE_DIGESTS + tuple(EVIDENCE_ENUMS)
# AT03 optional workflow kind: the producer's workflow.id, a bounded lower-case machine identifier (dot, dash or underscore
# separated words, at most 64 characters). It is distinct from workflow_identity, which stays the producer's workflow
# definition (definition_id) and is stored as it always was. A missing workflow_kind is unknown. A present but malformed,
# oversized or free-text value is dropped and only the content-free marker workflow_kind_status='invalid' is kept, so
# coverage can name it; the receipt itself is never rejected for it.
WORKFLOW_KIND_MAX = 64
WORKFLOW_KIND_RE = re.compile(r"[a-z][a-z0-9]*(?:[._-][a-z0-9]+)*")
WORKFLOW_KIND_INVALID = "invalid"
# Versioned mapping from workflow_kind to an observed workflow family. A valid kind that is not listed maps to unknown
# (unmapped), never to a guessed family. Identifiers come from the Obsidian Agent producer's workflow.id values; the
# five family names are also accepted as canonical kinds. Change the mapping only by adding a new version.
WORKFLOW_FAMILY_MAPPING_VERSION = 1
WORKFLOW_FAMILIES = ("research", "implementation", "writing", "planning", "administration", "other_known", "unknown")
WORKFLOW_FAMILY_MAPPING = {
    "research": "research", "workflow.research": "research", "workflow.research-synthesis-recovery": "research",
    "implementation": "implementation", "implementation-oa": "implementation", "implementation-telemetry": "implementation",
    "implementation-espansr": "implementation",
    "writing": "writing",
    "planning": "planning", "contextual-plan": "planning", "workflow.weekly": "planning",
    "administration": "administration",
    "workflow.batch": "other_known", "batch.advance": "other_known", "milestone.advance": "other_known",
    "workflow.harness": "other_known", "workflow.source-promotion": "other_known", "workflow.consolidation": "other_known",
    "workflow.daily-refresh": "other_known", "contextual": "other_known",
}


def workflow_kind_valid(value: Any) -> bool:
    return isinstance(value, str) and len(value) <= WORKFLOW_KIND_MAX and WORKFLOW_KIND_RE.fullmatch(value) is not None


def workflow_family(kind: Any) -> tuple[str, str | None]:
    """(family, unknown reason) for one validated workflow_kind under mapping version WORKFLOW_FAMILY_MAPPING_VERSION."""
    if kind is None:
        return "unknown", "not_declared"
    if not workflow_kind_valid(kind):
        return "unknown", "declared_invalid"
    family = WORKFLOW_FAMILY_MAPPING.get(kind)
    return (family, None) if family else ("unknown", "unmapped_kind")


# Keys a compatible redelivery may add to a stored receipt; a stored value is never replaced.
ENRICHMENT_FIELDS = LINEAGE_FIELDS + tuple(key for key in EVIDENCE_FIELDS if key not in LINEAGE_FIELDS) + ("workflow_kind",)
# A stored event and a redelivery are the same evidence only when these agree; anything else is an event id conflict.
EVENT_IDENTITY = ("producer", "kind", "outcome_id", "evidence_digest")
CONFLICT_SCHEMA = """
CREATE TABLE IF NOT EXISTS outcome_event_conflicts (
  event_id TEXT NOT NULL,
  incoming_digest TEXT NOT NULL,
  root_id TEXT NOT NULL,
  producer TEXT NOT NULL,
  kind TEXT NOT NULL,
  reason TEXT NOT NULL,
  observed_at TEXT NOT NULL,
  PRIMARY KEY(event_id, incoming_digest)
)
"""

MIGRATION_2 = """
PRAGMA foreign_keys=OFF;
PRAGMA legacy_alter_table=ON;
ALTER TABLE source_roots RENAME TO source_roots_v1;
CREATE TABLE source_roots (
  root_id TEXT PRIMARY KEY,
  vendor TEXT NOT NULL CHECK (vendor IN ('anthropic','openai','cursor')),
  host_os TEXT NOT NULL CHECK (host_os IN ('wsl','windows')),
  root_path TEXT NOT NULL,
  status TEXT NOT NULL,
  last_scan_at TEXT,
  last_success_at TEXT,
  files_seen INTEGER NOT NULL DEFAULT 0,
  files_changed INTEGER NOT NULL DEFAULT 0,
  files_reused INTEGER NOT NULL DEFAULT 0,
  missing_cached INTEGER NOT NULL DEFAULT 0,
  partial_files INTEGER NOT NULL DEFAULT 0,
  error_files INTEGER NOT NULL DEFAULT 0,
  scan_seconds REAL,
  strategy TEXT,
  detail_code TEXT,
  environment TEXT NOT NULL DEFAULT 'personal'
);
INSERT INTO source_roots(root_id,vendor,host_os,root_path,status,last_scan_at,last_success_at,files_seen,files_changed,files_reused,missing_cached,partial_files,error_files,scan_seconds,strategy,detail_code)
  SELECT root_id,vendor,host_os,root_path,status,last_scan_at,last_success_at,files_seen,files_changed,files_reused,missing_cached,partial_files,error_files,scan_seconds,strategy,detail_code FROM source_roots_v1;
DROP TABLE source_roots_v1;
PRAGMA legacy_alter_table=OFF;
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS receipt_roots (
  root_id TEXT PRIMARY KEY,
  producer TEXT NOT NULL,
  environment TEXT NOT NULL,
  root_path TEXT NOT NULL,
  status TEXT NOT NULL,
  last_scan_at TEXT,
  last_success_at TEXT,
  files_seen INTEGER NOT NULL DEFAULT 0,
  events_ingested INTEGER NOT NULL DEFAULT 0,
  events_rejected INTEGER NOT NULL DEFAULT 0,
  detail_code TEXT
);
CREATE TABLE IF NOT EXISTS receipt_cursors (
  root_id TEXT NOT NULL REFERENCES receipt_roots(root_id),
  relative_path TEXT NOT NULL,
  offset INTEGER NOT NULL,
  tail_sha256 TEXT,
  updated_at TEXT NOT NULL,
  PRIMARY KEY(root_id, relative_path)
);
CREATE TABLE IF NOT EXISTS outcome_events (
  event_id TEXT PRIMARY KEY,
  root_id TEXT NOT NULL,
  producer TEXT NOT NULL,
  kind TEXT NOT NULL,
  outcome_id TEXT,
  project_id TEXT,
  outcome_kind TEXT,
  at TEXT NOT NULL,
  ledger_seq INTEGER,
  linkage TEXT NOT NULL,
  vendor TEXT,
  client TEXT,
  host_os TEXT,
  environment TEXT,
  native_session_id TEXT,
  native_turn_id TEXT,
  status TEXT,
  evidence_digest TEXT NOT NULL,
  source_version TEXT,
  record_json TEXT NOT NULL,
  ingested_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS outcome_events_outcome ON outcome_events(outcome_id, at);
CREATE INDEX IF NOT EXISTS outcome_events_native ON outcome_events(vendor, native_session_id);
"""


def _iso(value: dt.datetime) -> str:
    return value.astimezone(dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def configured_receipt_roots(config: dict[str, Any]) -> list[dict[str, Any]]:
    obs = config.get("observatory") if isinstance(config.get("observatory"), dict) else {}
    rows = obs.get("receipt_roots") if isinstance(obs.get("receipt_roots"), list) else []
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw in rows:
        if not isinstance(raw, dict):
            continue
        root_id = str(raw.get("root_id") or "")
        producer = str(raw.get("producer") or "")
        environment = str(raw.get("environment") or "personal")
        if not re.fullmatch(r"[a-z][a-z0-9_]{1,39}", root_id) or root_id in seen or not PRODUCER_RE.fullmatch(producer) or environment not in {"personal", "work"}:
            raise ValueError("receipt_root_invalid")
        seen.add(root_id)
        out.append({"root_id": root_id, "producer": producer, "environment": environment, "path": Path(str(raw.get("path") or "")).expanduser()})
    return out


def normalize_environment(value: Any) -> str | None:
    """Lower-case a receipt environment label; None stays None so the root default applies."""

    if value is None:
        return None
    if not isinstance(value, str):
        return ""
    return value.strip().lower()


def _validate(record: Any, root: dict[str, Any]) -> tuple[dict[str, Any] | None, str | None]:
    """Return the record with its environment normalised, or a named rejection reason."""

    if not isinstance(record, dict):
        return None, "not_an_object"
    if record.get("interface") != RECEIPT_INTERFACE:
        return None, "interface_unknown"
    if record.get("producer") != root["producer"]:
        return None, "producer_mismatch"
    event_id = record.get("event_id")
    if not isinstance(event_id, str) or not re.fullmatch(r"[0-9a-f]{16,64}", event_id):
        return None, "event_id_invalid"
    kind = record.get("kind")
    if kind not in KINDS and kind != execution_timing.RECEIPT_KIND:
        return None, "kind_unknown"
    at = usage.parse_timestamp(record.get("at"))
    if at is None:
        return None, "timestamp_invalid"
    linkage = record.get("linkage")
    if linkage not in LINKAGES:
        return None, "linkage_invalid"
    digest = record.get("evidence_digest")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        return None, "evidence_digest_invalid"
    vendor = record.get("vendor")
    if vendor is not None and vendor not in RECEIPT_VENDORS:
        return None, "vendor_unknown"
    host_os = record.get("host_os")
    if host_os is not None and host_os not in {"wsl", "windows"}:
        return None, "host_os_unknown"
    environment = normalize_environment(record.get("environment"))
    if environment is not None:
        if environment not in ENVIRONMENTS:
            return None, "environment_unknown"
        record = {**record, "environment": environment}
    if kind in {"forecast.admitted", "forecast.observed"}:
        import forecasting

        try:
            return forecasting.receipt_metadata(record), None
        except (forecasting.MetadataError, TypeError, ValueError):
            return None, "forecast_metadata_invalid"
    if kind == execution_timing.RECEIPT_KIND:
        try:
            timing = execution_timing.receipt_metadata(record)
        except ValueError as error:
            return None, str(error)
        return {"kind": kind, "producer": root["producer"], "event_id": event_id, "timing": timing}, None
    # Only defined metadata crosses this boundary, including into private
    # record_json. Feedback words and arbitrary extra content stay with producer.
    allowed = {'interface','producer','event_id','ledger_seq','kind','at','outcome_id','project_id','outcome_kind','evidence_digest','linkage','vendor','client','host_os','environment','native_session_id','native_turn_id','status','disposition','phase','source_version','route_id','question_id','question_kind','source','adopted','effect_id','effect_kind','detail_digest','destination_digest','reason_digest','commit','model','usage','workflow_identity','policy_revision','effort','measurement_version','verdict','acceptance_basis','feedback_id','repair_of','command_id','action','tool_call_digest','tool_status','usage_scope','attempt_id','workflow_kind'} | set(LINEAGE_FIELDS) | set(EVIDENCE_FIELDS)
    clean = {k:v for k,v in record.items() if k in allowed}
    if 'workflow_kind' in clean and not workflow_kind_valid(clean['workflow_kind']):
        # Dropped, never echoed: only the fact that an unusable value was declared stays, as a fixed marker.
        del clean['workflow_kind']
        clean['workflow_kind_status'] = WORKFLOW_KIND_INVALID
    for key in LINEAGE_IDENTIFIERS:
        if key in clean and (not isinstance(clean[key], str) or not IDENTIFIER_RE.fullmatch(clean[key])):
            del clean[key]
    if 'scope_revision' in clean and (not isinstance(clean['scope_revision'], str) or not re.fullmatch(r'[0-9a-f]{64}', clean['scope_revision'])):
        del clean['scope_revision']
    if 'actor_origin' in clean and clean['actor_origin'] not in ACTOR_ORIGINS:
        del clean['actor_origin']
    for key in EVIDENCE_IDENTIFIERS:
        if key in clean and (not isinstance(clean[key], str) or not IDENTIFIER_RE.fullmatch(clean[key])):
            del clean[key]
    for key in EVIDENCE_DIGESTS:
        if key in clean and (not isinstance(clean[key], str) or not DIGEST_RE.fullmatch(clean[key])):
            del clean[key]
    for key, values in EVIDENCE_ENUMS.items():
        if key in clean and (not isinstance(clean[key], str) or clean[key] not in values):
            del clean[key]
    if 'usage' in clean and clean['usage'] is not None:
        if not isinstance(clean['usage'], dict):
            return None, 'usage_metadata_invalid'
        counters = {'input_tokens', 'cached_input_tokens', 'cache_creation_input_tokens', 'cache_read_input_tokens',
                    'cache_write_5m_tokens', 'cache_write_1h_tokens', 'cache_read_tokens', 'cache_write_tokens',
                    'output_tokens', 'reasoning_output_tokens', 'total_tokens'}
        usage_metadata = {k:v for k,v in clean['usage'].items() if k in counters}
        if any(not isinstance(v, int) or isinstance(v, bool) or v < 0 for v in usage_metadata.values()):
            return None, 'usage_metadata_invalid'
        clean['usage'] = usage_metadata
    if clean.get('verdict') not in (None, 'accepted', 'needs-changes'):
        return None, 'verdict_invalid'
    if clean.get('acceptance_basis') not in (None, 'human', 'review-recorded'):
        return None, 'acceptance_basis_invalid'
    if clean.get('tool_status') not in (None, 'started', 'succeeded', 'failed', 'unknown'):
        return None, 'tool_status_invalid'
    if clean.get('tool_call_digest') is not None and not re.fullmatch(r'[0-9a-f]{64}', str(clean['tool_call_digest'])):
        return None, 'tool_identity_invalid'
    if clean.get('usage_scope') not in (None, 'turn', 'cumulative'):
        return None, 'usage_scope_invalid'
    if clean.get('attempt_id') is not None and not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}', str(clean['attempt_id'])):
        return None, 'attempt_identity_invalid'
    return clean, None


def evidence_value(key: str, value: Any) -> Any:
    """A stored optional lineage or evidence value re-checked at read time, or None when it is not valid.

    Stores written before a field was validated may hold any value; readers treat such a value as absent.
    """

    if key in LINEAGE_IDENTIFIERS or key in EVIDENCE_IDENTIFIERS or key in ("repair_of", "attempt_id"):
        return value if isinstance(value, str) and IDENTIFIER_RE.fullmatch(value) else None
    if key in EVIDENCE_DIGESTS:
        return value if isinstance(value, str) and DIGEST_RE.fullmatch(value) else None
    if key in EVIDENCE_ENUMS:
        return value if isinstance(value, str) and value in EVIDENCE_ENUMS[key] else None
    if key == "actor_origin":
        return value if isinstance(value, str) and value in ACTOR_ORIGINS else None
    if key == "workflow_kind":
        return value if workflow_kind_valid(value) else None
    return None


def _merge_lineage(connection: sqlite3.Connection, event_id: str, record: dict[str, Any]) -> None:
    """Add allowlisted lineage and evidence keys an earlier delivery lacked; never replace a stored value."""

    lineage = {key: record[key] for key in ENRICHMENT_FIELDS if record.get(key) is not None}
    if not lineage:
        return
    stored_row = connection.execute("SELECT producer, kind, record_json FROM outcome_events WHERE event_id=?", (event_id,)).fetchone()
    if stored_row is None or stored_row[0] != record.get("producer") or stored_row[1] != record.get("kind"):
        return
    stored = json.loads(stored_row[2])
    missing = {key: value for key, value in lineage.items() if key not in stored}
    if missing:
        connection.execute("UPDATE outcome_events SET record_json=? WHERE event_id=?", (json.dumps({**stored, **missing}, sort_keys=True, separators=(",", ":")), event_id))


def _event_conflict(connection: sqlite3.Connection, event_id: str, record: dict[str, Any], at: str) -> str | None:
    """Why a redelivered ``event_id`` is not the stored evidence, or None when it is compatible.

    The stored receipt always stays. Compatible means the same producer, kind, outcome, event time and evidence
    digest, and no enrichment field naming a different value than the stored one.
    """

    stored_row = connection.execute("SELECT at, record_json FROM outcome_events WHERE event_id=?", (event_id,)).fetchone()
    if stored_row is None:
        return None
    stored = json.loads(stored_row[1])
    if any(stored.get(key) != record.get(key) for key in EVENT_IDENTITY) or stored_row[0] != at:
        return "incompatible_evidence"
    if any(key in stored and record.get(key) is not None and stored[key] != record[key] for key in ENRICHMENT_FIELDS):
        return "enrichment_value_differs"
    return None


def _record_conflict(connection: sqlite3.Connection, root_id: str, event_id: str, record: dict[str, Any], reason: str, observed_at: str) -> bool:
    """Keep one content-free row per distinct conflicting delivery; True only the first time it is seen."""

    connection.execute(CONFLICT_SCHEMA)
    incoming = hashlib.sha256(json.dumps(record, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    before = connection.total_changes
    connection.execute("INSERT OR IGNORE INTO outcome_event_conflicts VALUES(?,?,?,?,?,?,?)",
                       (event_id, incoming, root_id, str(record.get("producer")), str(record.get("kind")), reason, observed_at))
    return connection.total_changes > before


def _usage_row(file_id: str, record: dict[str, Any]) -> tuple[Any, ...] | None:
    if record.get("kind") != "usage.observed" or record.get("vendor") != "cursor":
        return None
    tokens = record.get("usage") if isinstance(record.get("usage"), dict) else {}
    session_id = str(record.get("native_session_id") or record.get("outcome_id") or "")
    if not session_id:
        return None
    timestamp = usage.parse_timestamp(record.get("at"))
    event_id = hashlib.sha256(f"cursor\x00{record['event_id']}".encode()).hexdigest()
    return (
        file_id, event_id, session_id, "cursor", str(record.get("host_os") or "windows"), usage.event_day(timestamp), usage.iso(timestamp),
        usage.safe_identifier(record.get("model") or "unknown"), usage.safe_int(tokens.get("input_tokens")), usage.safe_int(tokens.get("cached_input_tokens")), 0, 0, 0,
        usage.safe_int(tokens.get("cache_write_tokens")), usage.safe_int(tokens.get("output_tokens")), usage.safe_int(tokens.get("reasoning_output_tokens")), usage.safe_int(tokens.get("total_tokens")) or None,
    )


def ingest_receipt_root(connection: sqlite3.Connection, root: dict[str, Any], now: dt.datetime) -> dict[str, Any]:
    """Read new receipt bytes once, transactionally, and keep every event by id."""

    from observatory import OBSERVATION_INSERT, make_file_id

    execution_timing.ensure_schema(connection)
    observed_at = _iso(now)
    base: Path = root["path"]
    connection.execute("INSERT OR IGNORE INTO receipt_roots(root_id,producer,environment,root_path,status) VALUES(?,?,?,?,?)", (root["root_id"], root["producer"], root["environment"], str(base), "unknown"))
    if not base.is_dir():
        with connection:
            connection.execute("UPDATE receipt_roots SET status='absent',last_scan_at=?,detail_code='root_unavailable' WHERE root_id=?", (observed_at, root["root_id"]))
        return {"root_id": root["root_id"], "status": "absent", "files": 0, "ingested": 0, "rejected": 0}
    ingested = rejected = files = 0
    rejections: dict[str, int] = {}
    # Lineage metadata was discarded before LINEAGE_FIELDS were allowlisted. Re-read each already-consumed
    # file once from its start: ids keep the replay idempotent, only absent lineage keys are added to the
    # stored private record, and rejections already counted before the old cursor are not counted again.
    backfill_key = LINEAGE_BACKFILL_KEY + root["root_id"]
    backfill = connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='meta'").fetchone() is not None and \
        connection.execute("SELECT 1 FROM meta WHERE key=?", (backfill_key,)).fetchone() is None
    for path in sorted(p for p in base.glob("*.jsonl") if p.is_file() and not p.is_symlink()):
        files += 1
        relative = path.name
        cursor = connection.execute("SELECT offset, tail_sha256 FROM receipt_cursors WHERE root_id=? AND relative_path=?", (root["root_id"], relative)).fetchone()
        offset = int(cursor["offset"]) if cursor else 0
        counted_from = 0
        if backfill and cursor and offset > 0:
            counted_from = offset
            cursor = None
            offset = 0
        size = path.stat().st_size
        with path.open("rb") as handle:
            if cursor and offset > 0:
                handle.seek(max(0, offset - 64))
                tail = handle.read(min(64, offset))
                if size < offset or hashlib.sha256(tail).hexdigest() != cursor["tail_sha256"]:
                    offset = 0  # rewritten or truncated: re-read from the start; ids keep it idempotent
            handle.seek(offset)
            rows: list[tuple[Any, ...]] = []
            forecast_rows: list[dict[str, Any]] = []
            timing_rows: list[dict[str, Any]] = []
            usage_rows: list[tuple[Any, ...]] = []
            consumed = offset
            file_id = make_file_id(root["root_id"], relative)
            while True:
                line = handle.readline()
                if not line:
                    break
                if not line.endswith(b"\n"):
                    break  # torn tail: read next time
                fresh = consumed >= counted_from
                consumed += len(line)
                if len(line) > MAX_LINE_BYTES:
                    if fresh:
                        rejected += 1
                        rejections["line_too_long"] = rejections.get("line_too_long", 0) + 1
                    continue
                try:
                    raw = json.loads(line.decode("utf-8"))
                except (UnicodeDecodeError, ValueError):
                    if fresh:
                        rejected += 1
                        rejections["unparseable"] = rejections.get("unparseable", 0) + 1
                    continue
                record, problem = _validate(raw, root)
                if record is None:
                    if fresh:
                        rejected += 1
                        rejections[problem or "invalid"] = rejections.get(problem or "invalid", 0) + 1
                    continue
                if record["kind"] == execution_timing.RECEIPT_KIND:
                    timing_rows.append(record)
                    continue
                if record["kind"] in {"forecast.admitted", "forecast.observed"}:
                    forecast_rows.append(record)
                    continue
                rows.append(
                    (
                        record["event_id"], root["root_id"], root["producer"], record["kind"], record.get("outcome_id"), record.get("project_id"), record.get("outcome_kind"),
                        usage.iso(usage.parse_timestamp(record.get("at"))), record.get("ledger_seq") if isinstance(record.get("ledger_seq"), int) else None, record["linkage"],
                        record.get("vendor"), record.get("client"), record.get("host_os"), record.get("environment") or root["environment"], record.get("native_session_id"), record.get("native_turn_id"),
                        record.get("status") or record.get("disposition") or record.get("phase"), record["evidence_digest"], record.get("source_version"), json.dumps({**record, "environment":raw.get("environment")}, sort_keys=True, separators=(",", ":")), observed_at,
                    )
                )
                usage_row = _usage_row(file_id, record)
                if usage_row is not None:
                    usage_rows.append(usage_row)
            handle.seek(max(0, consumed - 64))
            tail_digest = hashlib.sha256(handle.read(min(64, consumed))).hexdigest() if consumed else None
        with connection:
            ingested += sum(execution_timing.ingest(connection, row) for row in timing_rows)
            if forecast_rows:
                import forecasting

                for record in forecast_rows:
                    result = forecasting.ingest_event(connection, root["root_id"], record, observed_at)
                    if result == "inserted":
                        ingested += 1
                    elif result == "conflict":
                        rejected += 1
                        rejections["forecast_event_conflict"] = rejections.get("forecast_event_conflict", 0) + 1
            if usage_rows:
                connection.execute(
                    "INSERT OR IGNORE INTO source_roots(root_id,vendor,host_os,root_path,status,environment) VALUES(?,?,?,?,?,?)",
                    (root["root_id"], "cursor", "windows", str(base), "receipts", root["environment"]),
                )
                connection.execute(
                    "INSERT OR IGNORE INTO source_files(file_id,root_id,relative_path,vendor,host_os,session_id,raw_cwd,observed_model,first_ts,last_ts,size_bytes,mtime_ns,cursor_offset,cursor_tail_sha256,partial_line,parser_state_json,last_scan_at,error_code) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (file_id, root["root_id"], relative, "cursor", "windows", None, None, "unknown", None, None, size, path.stat().st_mtime_ns, 0, None, 0, "{}", observed_at, None),
                )
                connection.execute("UPDATE source_files SET size_bytes=?, mtime_ns=?, last_scan_at=? WHERE file_id=?", (size, path.stat().st_mtime_ns, observed_at, file_id))
                connection.executemany(OBSERVATION_INSERT, usage_rows)
            for row in rows:
                before = connection.total_changes
                connection.execute(
                    "INSERT OR IGNORE INTO outcome_events VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", row
                )
                added = connection.total_changes - before
                ingested += added
                if not added:
                    incoming = json.loads(row[19])
                    conflict = _event_conflict(connection, row[0], incoming, row[7])
                    if conflict is None:
                        _merge_lineage(connection, row[0], incoming)
                    elif _record_conflict(connection, root["root_id"], row[0], incoming, conflict, observed_at):
                        rejected += 1
                        rejections["event_id_conflict"] = rejections.get("event_id_conflict", 0) + 1
            connection.execute(
                "INSERT INTO receipt_cursors(root_id,relative_path,offset,tail_sha256,updated_at) VALUES(?,?,?,?,?) ON CONFLICT(root_id,relative_path) DO UPDATE SET offset=excluded.offset, tail_sha256=excluded.tail_sha256, updated_at=excluded.updated_at",
                (root["root_id"], relative, consumed, tail_digest, observed_at),
            )
    with connection:
        if backfill:
            connection.execute("INSERT OR REPLACE INTO meta VALUES(?,?)", (backfill_key, observed_at))
        connection.execute(
            "UPDATE receipt_roots SET status=?, last_scan_at=?, last_success_at=?, files_seen=?, events_ingested=events_ingested+?, events_rejected=events_rejected+?, detail_code=? WHERE root_id=?",
            ("partial" if rejected else "ok", observed_at, observed_at, files, ingested, rejected, ",".join(f"{k}:{v}" for k, v in sorted(rejections.items())) or None, root["root_id"]),
        )
    return {"root_id": root["root_id"], "status": "partial" if rejected else "ok", "files": files, "ingested": ingested, "rejected": rejected, "rejections": rejections}


def ingest_receipt_roots(connection: sqlite3.Connection, config: dict[str, Any], now: dt.datetime) -> list[dict[str, Any]]:
    return [ingest_receipt_root(connection, root, now) for root in configured_receipt_roots(config)]


def public_rows(connection: sqlite3.Connection, *, as_of=None) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """One public row per outcome: counts, enums, times and linkage only."""

    import economics
    import observatory
    import outcome_quality

    # One ordered pass over the events serves these rows and the economic fields alike.
    with observatory.read_scope(connection):
        return _public_rows(connection, economics, outcome_quality, as_of=as_of)


# The columns public rows read from each outcome's first event only, fetched by that event's key.
FIRST_EVENT_COLUMNS = ("environment", "root_id", "producer", "outcome_kind", "project_id")
FIRST_EVENT_BATCH = 500


def _first_events(connection: sqlite3.Connection, event_ids: list[str]) -> dict[str, tuple[Any, ...]]:
    found: dict[str, tuple[Any, ...]] = {}
    for start in range(0, len(event_ids), FIRST_EVENT_BATCH):
        chunk = event_ids[start:start + FIRST_EVENT_BATCH]
        query = f"SELECT event_id, {', '.join(FIRST_EVENT_COLUMNS)} FROM outcome_events WHERE event_id IN ({','.join('?' * len(chunk))})"
        for row in connection.execute(query, chunk):
            found[row[0]] = tuple(row)[1:]
    return found


def _later(current: Any, event: Any, at: int) -> Any:
    """Of two events of one outcome, the later in stored order; ``event`` arrived later in the pass."""
    if current is None or event[0][at] != current[0][at] or event[1]["event_id"] > current[1]["event_id"]:
        return event
    return current


def _ends(events: list[Any], at: int) -> tuple[Any, Any]:
    """The first and last of one outcome's events in stored order (at, then event_id)."""
    first_at, last_at = events[0][0][at], events[-1][0][at]
    event_id = lambda event: event[1]["event_id"]
    return (min(itertools.takewhile(lambda event: event[0][at] == first_at, events), key=event_id),
            max(itertools.takewhile(lambda event: event[0][at] == last_at, reversed(events)), key=event_id))


def _public_rows(connection: sqlite3.Connection, economics: Any, outcome_quality: Any, *, as_of=None) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    public: list[dict[str, Any]] = []
    local: list[dict[str, Any]] = []
    root_environments = {str(row["root_id"]): normalize_environment(row["environment"]) for row in connection.execute("SELECT root_id, environment FROM receipt_roots")}
    column = outcome_quality.COLUMN
    OUTCOME, AT, STATUS, NATIVE = (column[name] for name in ("outcome_id", "at", "status", "native_session_id"))
    # event_id, kind, linkage and vendor are validated receipt fields stored verbatim in the record and its columns.
    by_outcome: dict[str, list[tuple[Any, ...]]] = {}
    for event in outcome_quality._outcome_records(connection):
        by_outcome.setdefault(str(event[0][OUTCOME]), []).append(event)
    outcomes = sorted(by_outcome.items())
    # The stored order inside one outcome is (at, event_id). The pass arrives in (at, ledger_seq, event_id)
    # order, so it is already ascending by at: an earlier event is only ever one with an equal at and a
    # smaller event_id. ``_later`` picks the stored order's last of two events without sorting them all.
    ends = [_ends(events, AT) for _outcome_id, events in outcomes]
    first_events = _first_events(connection, [first[1]["event_id"] for first, _last in ends])
    economic_fields = economics.outcome_fields(connection, as_of=as_of)
    for (outcome_id, events), (first, last) in zip(outcomes, ends):
        environment, root_id, producer, outcome_kind, project_id = first_events[first[1]["event_id"]]
        questions = answers = checks_passed = checks_failed = updates_applied = updates_failed = 0
        disposition, publication = None, None
        exact = correlated = False
        vendors: set[str] = set()
        natives: set[str] = set()
        for event in events:
            row, record = event
            kind, status, linkage, vendor, native = record["kind"], row[STATUS], record["linkage"], record.get("vendor"), row[NATIVE]
            if kind == "question.opened":
                questions += 1
            elif kind == "question.answered":
                answers += 1
            elif status:
                if kind == "outcome.disposition":
                    disposition = _later(disposition, event, AT)
                elif kind == "check.result":
                    checks_passed += str(status) in CHECKS_PASSED
                    checks_failed += str(status) in CHECKS_FAILED
                elif kind == "publication.result":
                    publication = _later(publication, event, AT)
                elif kind == "update.result":
                    updates_applied += str(status) in UPDATES_APPLIED
                    updates_failed += str(status) in UPDATES_FAILED
            if linkage == "exact":
                exact = True
            elif linkage == "correlated":
                correlated = True
            if vendor:
                vendors.add(str(vendor))
            if native:
                natives.add(str(native))
        public_id = "outc-" + hashlib.sha256(outcome_id.encode()).hexdigest()[:16]
        # Rows stored before environment normalisation existed (or by a future producer) validate at read time.
        environment = normalize_environment(environment)
        if environment not in ENVIRONMENTS:
            environment = root_environments.get(str(root_id))
        if environment not in ENVIRONMENTS:
            environment = "personal"
        item = {
            "outcome_id": public_id,
            "producer": str(producer),
            "environment": environment,
            "outcome_kind": outcome_kind,
            "first_at": first[0][AT],
            "last_at": last[0][AT],
            "events": len(events),
            "questions": questions,
            "answers": answers,
            "checks_passed": checks_passed,
            "checks_failed": checks_failed,
            "publication_status": str(publication[0][STATUS]) if publication else None,
            "updates_applied": updates_applied,
            "updates_failed": updates_failed,
            "disposition": str(disposition[0][STATUS]) if disposition else "active",
            "linkage": "exact" if exact else "correlated" if correlated else "unattributed",
            "vendors": sorted(vendors),
        }
        item.update(economic_fields.get(outcome_id, {}))
        public.append(item)
        local.append({**item, "internal_outcome_id": outcome_id, "project_id": project_id, "public_project_code": item.get('project_id'), "native_session_ids": sorted(natives)})
    return public, local


__all__ = ["ENRICHMENT_FIELDS", "ENVIRONMENTS", "EVIDENCE_ENUMS", "EVIDENCE_FIELDS", "KINDS", "MIGRATION_2", "RECEIPT_INTERFACE", "WORKFLOW_FAMILIES", "WORKFLOW_FAMILY_MAPPING", "WORKFLOW_FAMILY_MAPPING_VERSION", "configured_receipt_roots", "ingest_receipt_root", "ingest_receipt_roots", "normalize_environment", "public_rows", "workflow_family", "workflow_kind_valid"]
