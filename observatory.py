#!/usr/bin/env python3
"""Machine-wide, metadata-only LLM observatory store.

The SQLite database and every path-bearing derivative live beneath the local
state directory.  Public callers receive only aggregate numbers, generated
codes, enums, timestamps, and already-public loop identifiers.  Provider source
trees are opened read-only.
"""

from __future__ import annotations

import argparse
import collections
import contextlib
import errno
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import hashlib
import json
import math
import os
import re
import secrets
import sqlite3
import stat
import tempfile
import time
from pathlib import Path, PurePosixPath
from typing import Any, Iterable, Iterator

import usage
import cadence
from tools import attention as attention_ledger


STORE_SCHEMA_VERSION = 6
PUBLIC_SCHEMA_VERSION = 1
STORE_NAME = "observatory.sqlite3"
SALT_NAME = "project-salt-v1"
LOCAL_REGISTRY_NAME = "projects.local.json"
HOST_OSES = {"wsl", "windows"}
VENDORS = {"anthropic", "openai", "cursor"}
#: Transcript roots are scanned by vendor parser; Cursor has none here, so a
#: Cursor root must be a receipt root (see outcomes.py), never a transcript root.
TRANSCRIPT_VENDORS = {"anthropic", "openai"}
BUCKET_IDS = {"ad-hoc", "remote"}
TOKEN_COLUMNS = (
    "input_tokens",
    "cached_input_tokens",
    "cache_write_5m_tokens",
    "cache_write_1h_tokens",
    "cache_read_tokens",
    "cache_write_tokens",
    "output_tokens",
    "reasoning_output_tokens",
)
WINDOWS_DRIVE_RE = re.compile(r"^(?P<drive>[A-Za-z]):/(?P<tail>.*)$")
WSL_UNC_RE = re.compile(r"^//wsl(?:\.localhost|\$)/[^/]+(?P<tail>/.*)?$", re.IGNORECASE)


class ObservatoryError(RuntimeError):
    """Named failure that is safe to expose as a state code."""


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0)


def iso(value: dt.datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=dt.timezone.utc)
    return value.astimezone(dt.timezone.utc).replace(microsecond=0).isoformat()


def safe_int(value: Any, default: int = 0) -> int:
    if isinstance(value, bool):
        return int(value)
    try:
        return max(0, int(value))
    except (TypeError, ValueError, OverflowError):
        return default


def rounded(value: float | None, digits: int = 6) -> float | None:
    return round(value, digits) if value is not None and math.isfinite(value) else None


def json_text(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def private_directory(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path, 0o700)


def atomic_text(path: Path, value: str, mode: int | None = None) -> None:
    if mode is not None:
        private_directory(path.parent)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(value)
            handle.flush()
            os.fsync(handle.fileno())
        if mode is not None:
            os.chmod(temporary, mode)
        os.replace(temporary, path)
    except Exception:
        with contextlib.suppress(OSError):
            os.unlink(temporary)
        raise


def read_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


def load_or_create_salt(state_root: Path) -> str:
    private_directory(state_root)
    path = state_root / SALT_NAME
    try:
        value = path.read_text(encoding="ascii").strip()
    except OSError:
        value = ""
    if re.fullmatch(r"[0-9a-f]{64}", value):
        return value
    value = secrets.token_hex(32)
    atomic_text(path, value + "\n", 0o600)
    return value


def salted_digest(value: str, salt: str, length: int = 16) -> str:
    return hashlib.sha256((salt + "\x00" + value).encode("utf-8", errors="surrogatepass")).hexdigest()[:length]


def project_code(canonical_path: str, salt: str) -> str:
    return "proj-" + salted_digest(canonical_path.casefold(), salt, 8)


def path_fingerprint(canonical_path: str, salt: str) -> str:
    return "path-" + salted_digest(canonical_path.casefold(), salt, 16)


def public_session_id(vendor: str, session_id: str) -> str:
    return "sess-" + hashlib.sha256(f"{vendor}\x00{session_id}".encode()).hexdigest()[:16]


def canonicalize_path(value: str | None) -> str | None:
    """Canonicalize observed WSL, UNC, drive-letter, and mounted path forms.

    Native Linux paths retain case.  Paths naming a Windows volume are folded
    case-insensitively into the mounted-drive representation.  No filesystem
    access is performed.
    """
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip().replace("\\", "/")
    text = re.sub(r"/+", "/", text) if not text.startswith("//") else "//" + re.sub(r"/+", "/", text[2:])
    unc = WSL_UNC_RE.match(text)
    if unc:
        text = unc.group("tail") or "/"
    drive = WINDOWS_DRIVE_RE.match(text)
    if drive:
        text = f"/mnt/{drive.group('drive').lower()}/{drive.group('tail')}".casefold()
    elif re.match(r"^/mnt/[A-Za-z](?:/|$)", text, re.IGNORECASE):
        text = text.casefold()
    normalized = os.path.normpath(text)
    if not normalized.startswith("/"):
        return None
    return normalized


def relative_top(relative_path: str) -> str:
    parts = PurePosixPath(relative_path.replace("\\", "/")).parts
    return parts[0] if parts else ""


def _public_registry(project_root: Path) -> tuple[dict[str, dict[str, Any]], list[tuple[str, str]]]:
    public = read_json(project_root / "projects.json")
    public_rows = public.get("projects") if isinstance(public.get("projects"), list) else []
    public_by_id: dict[str, dict[str, Any]] = {}
    tail_rules: list[tuple[str, str]] = []
    for raw in public_rows:
        if not isinstance(raw, dict):
            continue
        project_id = str(raw.get("project_id") or "")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}", project_id):
            continue
        row = {
            "project_id": project_id,
            "public_label": raw.get("public_label") if isinstance(raw.get("public_label"), str) else None,
            "category": str(raw.get("category") or "project"),
            "notes": str(raw.get("notes") or ""),
            "match_fingerprints": sorted({str(item) for item in raw.get("match_fingerprints", []) if isinstance(item, str)}),
        }
        public_by_id[project_id] = row
        for tail in raw.get("public_tail_matches", []):
            if isinstance(tail, str) and re.fullmatch(r"[A-Za-z0-9._-]+", tail):
                tail_rules.append((tail.casefold(), project_id))
    return public_by_id, tail_rules


def read_registry(project_root: Path, state_root: Path) -> dict[str, Any]:
    """The registry the last collection resolved with, read without writing anything.

    Used to answer which measured repository a first-party consumer's declared
    checkout path belongs to, through the same ``resolve_project`` rules.
    """

    public_by_id, tail_rules = _public_registry(project_root)
    local = read_json(state_root / LOCAL_REGISTRY_NAME)
    mappings = [row for row in local.get("projects", []) if isinstance(row, dict) and isinstance(row.get("canonical_path"), str) and isinstance(row.get("project_id"), str)] if isinstance(local.get("projects"), list) else []
    return {"public": public_by_id, "mappings": mappings, "tail_rules": sorted(tail_rules)}


def normalize_registry(config: dict[str, Any], project_root: Path, salt: str) -> dict[str, Any]:
    public_by_id, tail_rules = _public_registry(project_root)
    obs_config = config.get("observatory") if isinstance(config.get("observatory"), dict) else {}
    local_rows = obs_config.get("registry_paths") if isinstance(obs_config.get("registry_paths"), list) else []
    mappings: list[dict[str, Any]] = []
    for raw in local_rows:
        if not isinstance(raw, dict):
            continue
        canonical = canonicalize_path(raw.get("path"))
        if not canonical:
            continue
        project_id = str(raw.get("project_id") or project_code(canonical, salt))
        match = str(raw.get("match") or "exact")
        if match not in {"exact", "prefix"}:
            match = "exact"
        public_row = public_by_id.get(project_id, {})
        expected_fingerprints = set(public_row.get("match_fingerprints", []))
        observed_fingerprint = path_fingerprint(canonical, salt)
        if public_row and not public_row.get("public_label") and observed_fingerprint not in expected_fingerprints:
            raise ObservatoryError("anonymous_registry_fingerprint_mismatch")
        mappings.append(
            {
                "canonical_path": canonical,
                "fingerprint": observed_fingerprint,
                "project_id": project_id,
                "match": match,
                "public_label": public_row.get("public_label"),
                "category": public_row.get("category") or str(raw.get("category") or "project"),
                "real_name": str(raw.get("real_name") or Path(canonical).name),
            }
        )
    mappings.sort(key=lambda item: (-len(item["canonical_path"]), item["project_id"]))
    local_value = {
        "schema_version": PUBLIC_SCHEMA_VERSION,
        "salt_id": hashlib.sha256(salt.encode()).hexdigest()[:12],
        "projects": mappings,
    }
    atomic_text(configured_state_root(config) / LOCAL_REGISTRY_NAME, json.dumps(local_value, indent=2, sort_keys=True) + "\n", 0o600)
    return {"public": public_by_id, "mappings": mappings, "tail_rules": sorted(tail_rules)}


FILING_WINDOW_DAYS = 90
LINK_RESOLUTIONS = ("worktree", "clone_origin", "automatic")
BUCKET_RESOLUTIONS = ("remote_source", "unregistered_cwd", "cwd_unavailable")
RESOLUTIONS = ("public_tail", "registry_exact", "registry_rollup") + LINK_RESOLUTIONS + BUCKET_RESOLUTIONS
LINK_ISSUE = "worktree_unreadable"
_SCP_ORIGIN = re.compile(r"^(?:[^@/\s]+@)?(?P<host>[^:/\s]{2,}):(?P<path>[^/].*)$")
_URL_ORIGIN = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*://(?P<authority>[^/]*)(?P<path>/.*)?$")
_ORIGIN_SECTION = re.compile(r'^\s*\[\s*remote\s+"origin"\s*\]\s*$')
_ANY_SECTION = re.compile(r"^\s*\[")
_URL_KEY = re.compile(r"^\s*url\s*=\s*(?P<value>.*?)\s*$", re.IGNORECASE)
# Folders that never name a repository, even if one sits there: the filesystem root,
# scratch roots and home folders. Nothing is ever taken from a folder name or a hash.
_NOT_A_REPOSITORY = re.compile(r"^(?:/|/tmp|/var/tmp|/dev/shm|/home|/home/[^/]+|/root|/mnt/[a-z]|/mnt/[a-z]/users|/mnt/[a-z]/users/[^/]+)$", re.IGNORECASE)

FILING_SCHEMA = """
CREATE TABLE IF NOT EXISTS folder_links (
  canonical_path TEXT PRIMARY KEY,
  repository_path TEXT NOT NULL,
  origin_digest TEXT,
  via TEXT NOT NULL CHECK (via IN ('worktree','repository')),
  first_seen_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS registered_origins (
  canonical_path TEXT NOT NULL,
  origin_digest TEXT NOT NULL,
  first_seen_at TEXT NOT NULL,
  last_seen_at TEXT,
  PRIMARY KEY (canonical_path, origin_digest)
);
CREATE TABLE IF NOT EXISTS automatic_projects (
  project_code TEXT PRIMARY KEY,
  key_kind TEXT NOT NULL CHECK (key_kind IN ('origin','path')),
  repository_path TEXT NOT NULL,
  origin_digest TEXT,
  registered_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS automatic_project_keys (
  match_key TEXT PRIMARY KEY,
  project_code TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS session_link_issues (
  session_key TEXT PRIMARY KEY,
  detail_code TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS filing_activity (
  subject TEXT PRIMARY KEY,
  kind TEXT NOT NULL,
  project_id TEXT NOT NULL,
  last_session_at TEXT,
  activity TEXT NOT NULL CHECK (activity IN ('active','inactive')),
  observed_at TEXT NOT NULL
);
"""
# Lasting, restricted filing evidence that --rebuild copies; the rest is regenerated.
FILING_PRESERVED_TABLES = ("folder_links", "registered_origins", "automatic_projects", "automatic_project_keys")


def ensure_schema_statements(connection: sqlite3.Connection, script: str) -> None:
    """Create tables one statement at a time: unlike executescript, this never commits an open transaction."""
    for statement in script.split(";"):
        if statement.strip():
            connection.execute(statement)


def ensure_filing_schema(connection: sqlite3.Connection) -> None:
    ensure_schema_statements(connection, FILING_SCHEMA)
    columns = {str(row[1]) for row in connection.execute("PRAGMA table_info(registered_origins)")}
    if "last_seen_at" not in columns:  # additive: a store made before current origins were tracked
        connection.execute("ALTER TABLE registered_origins ADD COLUMN last_seen_at TEXT")


def normalize_origin(url: Any) -> str | None:
    """Normalize an origin remote: lowercase host; drop scheme, user info and port; scp form to a path; no .git."""
    if not isinstance(url, str) or not url.strip():
        return None
    text = url.strip()
    match = _URL_ORIGIN.match(text)
    if match and not text.lower().startswith("file://"):
        authority = match.group("authority").rsplit("@", 1)[-1]
        host = re.sub(r":\d*$", "", authority).lower()
        path = match.group("path") or ""
    elif match:
        host, path = "", match.group("path") or ""
    elif (scp := _SCP_ORIGIN.match(text)) and not re.fullmatch(r"[A-Za-z]", scp.group("host")):
        host, path = scp.group("host").lower(), "/" + scp.group("path")
    else:
        host, path = "", text
    if not host:
        local = canonicalize_path(path)
        if not local:
            return None
        value = local
    else:
        value = host + "/" + path.strip("/")
    value = value.rstrip("/")
    if value.endswith(".git"):
        value = value[:-4]
    value = value.rstrip("/")
    return value or None


def origin_digest(normalized: str, salt: str) -> str:
    """The only stored or compared form of an origin: never the URL."""
    return "orig-" + salted_digest("origin\x00" + normalized, salt, 32)


def _read_small_text(path: Path, limit: int = 262144) -> str | None:
    try:
        with open(path, "rb") as handle:
            data = handle.read(limit + 1)
    except OSError:
        return None
    if len(data) > limit:
        return None
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        return None


def _origin_of(git_dir: Path, salt: str) -> tuple[str | None, bool]:
    """(salted origin digest or None, unreadable) from a git directory's config file; git is never run."""
    text = _read_small_text(git_dir / "config")
    if text is None:
        try:
            return None, (git_dir / "config").exists()
        except OSError:
            return None, True
    inside = False
    for line in text.splitlines():
        if _ORIGIN_SECTION.match(line):
            inside = True
            continue
        if _ANY_SECTION.match(line):
            inside = False
            continue
        if inside and (key := _URL_KEY.match(line)):
            normalized = normalize_origin(key.group("value").strip('"'))
            return (origin_digest(normalized, salt) if normalized else None), False
    return None, False


def _pointer_path(raw: str, relative_to: Path) -> Path:
    """A pointer file's path: Windows and WSL network forms map as session folders do; relative paths join their base."""
    text = raw.strip()
    if WINDOWS_DRIVE_RE.match(text.replace("\\", "/")) or text.startswith(("//", "\\\\")):
        mapped = canonicalize_path(text)
        if mapped:
            return Path(mapped)
    text = text.replace("\\", "/")
    return Path(os.path.normpath(text if os.path.isabs(text) else relative_to / text))


def _pointer_target(folder: Path, dotgit: Path) -> tuple[Path, Path | None] | None:
    """A ``.git`` file's gitdir and the common directory its commondir names; None when unreadable.

    Any OSError (permission, name too long, I/O) reads as unreadable, never as a failed collection.
    """
    try:
        text = _read_small_text(dotgit, 4096)
        if text is None:
            return None
        line = next((item for item in text.splitlines() if item.strip()), "")
        if not line.startswith("gitdir:"):
            return None
        raw = line[len("gitdir:"):].strip()
        if not raw:
            return None
        git_dir = _pointer_path(raw, folder)
        if not git_dir.is_dir() or not (git_dir / "HEAD").is_file():
            return None
        common_file = git_dir / "commondir"
        if not common_file.exists():
            return git_dir, None
        common_text = _read_small_text(common_file, 4096)
        if common_text is None or not common_text.strip():
            return None
        common = _pointer_path(common_text.strip().splitlines()[0], git_dir)
        if not common.is_dir():
            return None
        return git_dir, common
    except OSError:
        return None


def _git_directory_state(dotgit: Path) -> str:
    """``repository``, ``not_a_repository`` (readable, but without git's valid HEAD, objects and refs) or ``unreadable``."""
    try:
        head = os.stat(dotgit / "HEAD")
        objects = os.stat(dotgit / "objects")
        refs = os.stat(dotgit / "refs")
    except (FileNotFoundError, NotADirectoryError):
        return "not_a_repository"
    except OSError:
        return "unreadable"
    if not (stat.S_ISREG(head.st_mode) and stat.S_ISDIR(objects.st_mode) and stat.S_ISDIR(refs.st_mode)):
        return "not_a_repository"
    text = _read_small_text(dotgit / "HEAD", 4096)
    if text is None:
        return "unreadable"
    value = text.strip()
    if value.startswith("ref:") and value[4:].strip().startswith("refs/") or re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", value):
        return "repository"
    return "not_a_repository"


def probe_repository(canonical: str, salt: str) -> tuple[dict[str, Any] | None, str | None]:
    """Find a folder's repository during collection only, by reading git's own pointer files.

    Returns (link, issue). A link names the repository's main folder, its salted origin digest
    and whether a worktree pointer was followed. Walking up from the folder, a readable ``.git``
    folder that is not a repository (no valid HEAD, objects and refs) is skipped, as git skips it.
    The search stops at an invalid or unreadable ``.git`` file and at a ``.git`` folder that cannot
    be read: the folder then has no repository and reports worktree_unreadable, never an enclosing
    repository. An unreadable origin is skipped and reported; no folder name, scratch folder or hash
    ever names a repository.
    """
    try:
        folder = Path(canonical)
        if not folder.is_dir():
            return None, None
    except OSError:
        return None, None
    for directory in (folder, *folder.parents):
        if _NOT_A_REPOSITORY.match(str(directory)):
            break
        dotgit = directory / ".git"
        try:
            dotgit.lstat()
        except (FileNotFoundError, NotADirectoryError):
            continue
        except OSError:
            return None, LINK_ISSUE  # whether this folder has a .git entry cannot be known
        try:
            is_dir, is_file = dotgit.is_dir(), dotgit.is_file()
        except OSError:
            return None, LINK_ISSUE
        if is_dir:
            state = _git_directory_state(dotgit)
            if state == "not_a_repository":
                continue  # as git does: a readable .git folder that is not a repository is skipped
            if state == "unreadable":
                return None, LINK_ISSUE  # cannot be read: reported, never an enclosing repository guessed
            origin, unreadable = _origin_of(dotgit, salt)
            repository = canonicalize_path(str(directory))
            return ({"repository_path": repository, "origin_digest": origin, "via": "repository"} if repository else None), \
                (LINK_ISSUE if unreadable else None)
        if not is_file:
            return None, LINK_ISSUE
        target = _pointer_target(directory, dotgit)
        if target is None:
            return None, LINK_ISSUE
        git_dir, common = target
        if common is None:
            # A separate git directory (submodule or --separate-git-dir): this folder is the repository.
            main, via, config_dir = directory, "repository", git_dir
        else:
            main = common.parent if common.name == ".git" else common
            via, config_dir = "worktree", common
        repository = canonicalize_path(str(main))
        if not repository or _NOT_A_REPOSITORY.match(repository):
            return None, None
        origin, unreadable = _origin_of(config_dir, salt)
        return {"repository_path": repository, "origin_digest": origin, "via": via}, (LINK_ISSUE if unreadable else None)
    return None, None


def _rule_match(canonical: str, registry: dict[str, Any]) -> dict[str, Any] | None:
    """The existing folder rules, in their order: public tail, then registered paths exact or prefix."""
    tail = Path(canonical).name.casefold()
    for expected_tail, project_id in registry.get("tail_rules", []):
        if tail == expected_tail:
            row = registry["public"][project_id]
            return {"project_id": project_id, "public_label": row.get("public_label"),
                    "category": row.get("category") or "project", "resolution": "public_tail"}
    folded = canonical.casefold()
    for mapping in registry.get("mappings", []):
        base = mapping["canonical_path"].casefold()
        exact = folded == base
        prefix = folded.startswith(base.rstrip("/") + "/")
        if exact or (mapping["match"] == "prefix" and prefix):
            return {"project_id": mapping["project_id"], "public_label": mapping.get("public_label"),
                    "category": mapping.get("category") or "project",
                    "resolution": "registry_exact" if exact else "registry_rollup"}
    return None


def folder_link(canonical: str, registry: dict[str, Any]) -> dict[str, Any] | None:
    """The one link that decides a folder: its own recorded link, else the repository this collection found
    for it without an unreadable piece (``run_links``, never recorded). Never an enclosing folder's link: a
    folder that cannot be probed and has no link of its own keeps its bucket."""
    key = canonical.casefold()
    return (registry.get("links") or {}).get(key) or (registry.get("run_links") or {}).get(key)


def automatic_key(kind: str, value: str) -> str:
    return f"{kind}:{value.casefold() if kind == 'path' else value}"


def repository_project(link: dict[str, Any], registry: dict[str, Any]) -> dict[str, Any] | None:
    """File a repository: registered by its folder's rules or its origin, else its automatic registration."""
    worktree = link.get("via") == "worktree"
    repository = str(link["repository_path"])
    hit = _rule_match(repository, registry)
    if hit:
        return {**hit, "resolution": "worktree" if worktree else "automatic"}
    # Match order: each registry entry's current origin, then automatic registrations, and only then an entry's
    # earlier origins, so an origin a registered checkout no longer has never outranks a current match.
    origin = link.get("origin_digest")
    registered = (registry.get("origins") or {}).get(origin) if origin else None
    if registered:
        return {**registered, "resolution": "worktree" if worktree else "clone_origin"}
    keys = registry.get("automatic") or {}
    code = keys.get(automatic_key("path", repository)) or (keys.get(automatic_key("origin", origin)) if origin else None)
    if code:
        return {"project_id": code, "public_label": None, "category": "project",
                "resolution": "worktree" if worktree else "automatic"}
    earlier = (registry.get("earlier_origins") or {}).get(origin) if origin else None
    if earlier:
        return {**earlier, "resolution": "worktree" if worktree else "clone_origin"}
    return None


def resolve_project(
    raw_cwd: str | None,
    relative_path: str,
    registry: dict[str, Any],
    salt: str,
) -> dict[str, Any]:
    """One resolution per session, in order: folder rules, the folder's repository, then a bucket.

    ``registry`` may carry ``links`` (recorded folder links), ``origins`` (registered origin
    digests) and ``automatic`` (automatic registration keys); nothing here runs git. An SSH
    source follows the same order on its recorded folder.
    """
    top = relative_top(relative_path)
    remote = top.casefold().startswith("ssh-")
    canonical = canonicalize_path(raw_cwd)
    link = None
    if canonical:
        filed = _rule_match(canonical, registry)
        if filed is None:
            link = folder_link(canonical, registry)
            filed = repository_project(link, registry) if link else None
        if filed is not None:
            return {
                "project_id": filed["project_id"],
                "project_code": filed["project_id"],
                "public_label": filed.get("public_label"),
                "category": filed.get("category") or "project",
                "canonical_path": canonical,
                "resolution": filed["resolution"],
                "candidate_code": None,
                "registered": True,
            }
    if remote:
        return {
            "project_id": "remote",
            "project_code": "remote",
            "public_label": "remote",
            "category": "remote",
            "canonical_path": None,
            "resolution": "remote_source",
            "candidate_code": None,
            "registered": True,
        }
    candidate_key = canonical or f"source:{top.casefold()}"
    return {
        "project_id": "ad-hoc",
        "project_code": "ad-hoc",
        "public_label": "ad-hoc",
        "category": "ad-hoc",
        "canonical_path": canonical,
        "resolution": "unregistered_cwd" if canonical else "cwd_unavailable",
        # Only a folder outside any repository stays an unregistered candidate; a folder whose
        # repository pointer could not be read is not known to be outside one.
        "candidate_code": None if link is not None or (canonical and canonical.casefold() in registry.get("issue_folders", ()))
        else project_code(candidate_key, salt),
        "registered": False,
    }


def filing_registry(connection: sqlite3.Connection, registry: dict[str, Any]) -> dict[str, Any]:
    """The registry plus the store's recorded links, registered origins and automatic registrations.

    Used inside reads: only stored evidence, never git or the filesystem.
    """
    return {**registry, **read_memo(connection, "filing_store", lambda: _filing_store(connection))}


def _filing_store(connection: sqlite3.Connection) -> dict[str, Any]:
    links: dict[str, dict[str, Any]] = {}
    automatic: dict[str, str] = {}
    origins: dict[str, dict[str, Any]] = {}
    earlier: dict[str, dict[str, Any]] = {}
    if has_table(connection, "folder_links"):
        for row in connection.execute("SELECT canonical_path, repository_path, origin_digest, via FROM folder_links"):
            links[str(row[0]).casefold()] = {"repository_path": row[1], "origin_digest": row[2], "via": row[3]}
    if has_table(connection, "automatic_project_keys"):
        automatic = {str(row[0]): str(row[1]) for row in connection.execute("SELECT match_key, project_code FROM automatic_project_keys")}
    def stored_origins(key: str) -> dict[str, dict[str, Any]]:
        row = connection.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone() if has_table(connection, "meta") else None
        with contextlib.suppress(TypeError, ValueError):
            stored = json.loads(row[0]) if row else None
            return {str(k): dict(v) for k, v in stored.items() if isinstance(v, dict)} if isinstance(stored, dict) else {}
        return {}

    origins = stored_origins("filing_registered_origins")  # each registry entry's current origin
    earlier = stored_origins("filing_earlier_origins")
    return {"links": links, "automatic": automatic, "origins": origins, "earlier_origins": earlier}


def _registered_origins(connection: sqlite3.Connection, registry: dict[str, Any], links: dict[str, dict[str, Any]],
                        salt: str, observed_at: str) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """(current, earlier): origin digest -> registered project, from each registry path that is itself a repository.

    A registry folder's link is recorded when first observed, like a session folder's, and every origin the folder
    is read with is kept (``registered_origins``, copied through --rebuild) with when it was last read. Its current
    origin is the one read this run, or the most recently read one when the folder cannot be read now; the others
    are earlier origins, which match only after automatic registrations, so a clone stays filed after an origin
    changes while an origin the checkout no longer has never outranks a current match. Entries keep registry order.
    """
    recorded: dict[str, list[tuple[str, str]]] = {}
    for path, digest, first, last in connection.execute(
            "SELECT canonical_path, origin_digest, first_seen_at, last_seen_at FROM registered_origins"):
        recorded.setdefault(str(path).casefold(), []).append((str(last or first or ""), str(digest)))
    current_of: dict[str, str | None] = {}
    for mapping in registry.get("mappings", []):
        path = mapping["canonical_path"]
        folded = path.casefold()
        link = links.get(folded)
        found, issue = probe_repository(path, salt)
        current = None
        if found and not issue and found["repository_path"].casefold() == folded:
            if link is None:
                connection.execute("INSERT OR IGNORE INTO folder_links VALUES(?,?,?,?,?)",
                                   (path, found["repository_path"], found["origin_digest"], found["via"], observed_at))
                links[folded] = link = found
            current = found.get("origin_digest")
            if current:
                connection.execute("INSERT INTO registered_origins(canonical_path, origin_digest, first_seen_at, last_seen_at) "
                                   "VALUES(?,?,?,?) ON CONFLICT(canonical_path, origin_digest) DO UPDATE SET last_seen_at=excluded.last_seen_at",
                                   (path, current, observed_at, observed_at))
                recorded.setdefault(folded, []).append((observed_at, current))
        elif recorded.get(folded):
            current = max(recorded[folded])[1]  # the most recently read origin
        elif link and link.get("origin_digest") and str(link["repository_path"]).casefold() == folded:
            current = link["origin_digest"]  # recorded with the folder's first link
        current_of[folded] = current
    origins: dict[str, dict[str, Any]] = {}
    earlier: dict[str, dict[str, Any]] = {}
    entries = [(mapping, mapping["canonical_path"].casefold()) for mapping in registry.get("mappings", [])]
    project = lambda mapping: {"project_id": mapping["project_id"], "public_label": mapping.get("public_label"),  # noqa: E731
                               "category": mapping.get("category") or "project"}
    for mapping, folded in entries:
        if current_of.get(folded):
            origins.setdefault(current_of[folded], project(mapping))
    for mapping, folded in entries:
        link = links.get(folded)
        digests = [digest for _seen, digest in sorted(recorded.get(folded, []), reverse=True)]
        if link and link.get("origin_digest") and str(link["repository_path"]).casefold() == folded:
            digests.append(link["origin_digest"])
        for digest in digests:
            if digest not in origins:
                earlier.setdefault(digest, project(mapping))
    return origins, earlier


def prepare_filing(
    connection: sqlite3.Connection,
    registry: dict[str, Any],
    salt: str,
    sessions: list[tuple[str, str | None, str | None]],
    now: dt.datetime,
) -> tuple[dict[str, Any], dict[str, str]]:
    """Collection only: record new folder links, register recent repositories, return the filing registry.

    ``sessions`` holds (session_key, canonical folder, last observation). Links are recorded once,
    when first observed, so a session stays filed after its worktree is deleted. A repository found
    despite an unreadable piece files its session for this collection only (``run_links``) and the
    session reports worktree_unreadable. Filing and registration use the same link: a repository no
    registry entry covers is registered when a session it files has a last observation in the last
    FILING_WINDOW_DAYS, and a registration is kept once made. Returns the registry and link issues.
    """
    ensure_filing_schema(connection)
    filing = filing_registry(connection, registry)
    links = filing["links"]
    observed_at = iso(now) or ""
    origins, earlier = _registered_origins(connection, registry, links, salt, observed_at)
    connection.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('filing_registered_origins',?)", (json_text(origins),))
    connection.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('filing_earlier_origins',?)", (json_text(earlier),))
    filing["origins"], filing["earlier_origins"] = origins, earlier
    run_links: dict[str, dict[str, Any]] = {}
    issue_folders: set[str] = set()
    filing["run_links"] = run_links
    filing["issue_folders"] = issue_folders
    probed: dict[str, tuple[dict[str, Any] | None, str | None]] = {}
    issues: dict[str, str] = {}
    session_links: list[tuple[dict[str, Any], str | None]] = []
    for key, canonical, last in sessions:
        if not canonical or _rule_match(canonical, registry) is not None:
            continue
        folded = canonical.casefold()
        if folded not in links:
            if canonical not in probed:
                probed[canonical] = probe_repository(canonical, salt)
            found, issue = probed[canonical]
            if issue:
                issues[key] = issue
                issue_folders.add(folded)
                if found:
                    run_links[folded] = found  # decided without the unreadable piece, never recorded
            elif found:
                connection.execute("INSERT OR IGNORE INTO folder_links VALUES(?,?,?,?,?)",
                                   (canonical, found["repository_path"], found["origin_digest"], found["via"], observed_at))
                links[folded] = found
        link = folder_link(canonical, filing)
        if link is not None:
            session_links.append((link, last))
    cutoff = iso(now - dt.timedelta(days=FILING_WINDOW_DAYS)) or ""
    automatic = filing["automatic"]
    for link, last in sorted(session_links, key=lambda item: (str(item[0]["repository_path"]), str(item[1] or ""))):
        if not last or last < cutoff or repository_project(link, filing) is not None:
            continue
        repository = str(link["repository_path"])
        origin = link.get("origin_digest")
        kind, value = ("origin", origin) if origin else ("path", repository.casefold())
        code = project_code(value, salt)
        if code in registry["public"] or code in BUCKET_IDS:
            continue
        connection.execute("INSERT OR IGNORE INTO automatic_projects VALUES(?,?,?,?,?)", (code, kind, repository, origin, observed_at))
        for match_key in [automatic_key("path", repository)] + ([automatic_key("origin", origin)] if origin else []):
            connection.execute("INSERT OR IGNORE INTO automatic_project_keys VALUES(?,?)", (match_key, code))
            automatic.setdefault(match_key, code)
    return filing, issues


def record_activity(connection: sqlite3.Connection, now: dt.datetime) -> None:
    """Flag registry entries and automatic registrations with no session in FILING_WINDOW_DAYS as inactive.

    Restricted and regenerated each collection; nothing is deleted and an inactive entry still files sessions.
    """
    ensure_filing_schema(connection)
    cutoff = iso(now - dt.timedelta(days=FILING_WINDOW_DAYS)) or ""
    observed_at = iso(now) or ""
    last = {str(row[0]): row[1] for row in connection.execute("SELECT project_id, max(last_ts) FROM sessions GROUP BY project_id")}
    connection.execute("DELETE FROM filing_activity WHERE kind IN ('registry','automatic')")
    subjects: list[tuple[str, str, str]] = []
    registry_ids = set(json.loads(row[0]) if (row := connection.execute("SELECT value FROM meta WHERE key='filing_registry_ids'").fetchone()) else [])
    subjects += [("registry:" + pid, "registry", pid) for pid in sorted(registry_ids)]
    subjects += [("automatic:" + str(row[0]), "automatic", str(row[0])) for row in connection.execute("SELECT project_code FROM automatic_projects ORDER BY project_code")]
    for subject, kind, pid in subjects:
        seen = last.get(pid)
        connection.execute("INSERT OR REPLACE INTO filing_activity VALUES(?,?,?,?,?,?)",
                           (subject, kind, pid, seen, "active" if seen and seen >= cutoff else "inactive", observed_at))


def record_root_activity(connection: sqlite3.Connection, kind: str, roots: list[tuple[str, str]], now: dt.datetime) -> None:
    """Activity of code roots (configured or derived): their project's last session date."""
    ensure_filing_schema(connection)
    cutoff = iso(now - dt.timedelta(days=FILING_WINDOW_DAYS)) or ""
    observed_at = iso(now) or ""
    connection.execute("DELETE FROM filing_activity WHERE kind=?", (kind,))
    for root_id, pid in roots:
        seen = connection.execute("SELECT max(last_ts) FROM sessions WHERE project_id=?", (pid,)).fetchone()[0]
        connection.execute("INSERT OR REPLACE INTO filing_activity VALUES(?,?,?,?,?,?)",
                           (f"{kind}:{root_id}", kind, pid, seen, "active" if seen and seen >= cutoff else "inactive", observed_at))


def preserve_filing_history(canonical: Path, target: sqlite3.Connection) -> int:
    """Copy recorded folder links and automatic registrations through --rebuild."""
    ensure_filing_schema(target)
    if not canonical.is_file():
        return 0
    source = sqlite3.connect(f"file:{canonical}?mode=ro", uri=True)
    copied = 0
    try:
        tables = {str(row[0]) for row in source.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        with target:
            for table in FILING_PRESERVED_TABLES:
                if table not in tables:
                    continue
                columns = [str(row[1]) for row in source.execute(f"PRAGMA table_info({table})")]
                names = ",".join(columns)
                rows = source.execute(f"SELECT {names} FROM {table}").fetchall()
                target.executemany(f"INSERT OR IGNORE INTO {table}({names}) VALUES({','.join('?' for _ in columns)})", rows)
                copied += len(rows)
    finally:
        source.close()
    return copied


def configured_state_root(config: dict[str, Any]) -> Path:
    text = str(config.get("cache_root") or "").strip()
    return Path(text).expanduser() if text else Path.home() / ".local" / "state" / "agent-telemetry"


def configured_roots(config: dict[str, Any]) -> list[dict[str, Any]]:
    obs = config.get("observatory") if isinstance(config.get("observatory"), dict) else {}
    rows = obs.get("roots") if isinstance(obs.get("roots"), list) else []
    output: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw in rows:
        if not isinstance(raw, dict):
            continue
        root_id = str(raw.get("root_id") or "")
        vendor = str(raw.get("vendor") or "")
        host_os = str(raw.get("host_os") or "")
        path = Path(str(raw.get("path") or "")).expanduser()
        if not re.fullmatch(r"[a-z][a-z0-9_]{1,39}", root_id) or root_id in seen:
            raise ObservatoryError("root_id_invalid_or_duplicate")
        if vendor not in TRANSCRIPT_VENDORS or host_os not in HOST_OSES:
            raise ObservatoryError("root_enum_invalid" if vendor != "cursor" else "cursor_roots_are_receipt_roots")
        seen.add(root_id)
        output.append(
            {
                "root_id": root_id,
                "vendor": vendor,
                "host_os": host_os,
                "path": path,
                "backfill_timeout_seconds": float(raw.get("backfill_timeout_seconds") or 900),
                "incremental_timeout_seconds": float(raw.get("incremental_timeout_seconds") or 240),
            }
        )
    return output


MIGRATION_1 = """
CREATE TABLE IF NOT EXISTS meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS source_roots (
  root_id TEXT PRIMARY KEY,
  vendor TEXT NOT NULL CHECK (vendor IN ('anthropic','openai')),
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
  detail_code TEXT
);
CREATE TABLE IF NOT EXISTS source_files (
  file_id TEXT PRIMARY KEY,
  root_id TEXT NOT NULL REFERENCES source_roots(root_id),
  relative_path TEXT NOT NULL,
  vendor TEXT NOT NULL,
  host_os TEXT NOT NULL,
  session_id TEXT,
  raw_cwd TEXT,
  observed_model TEXT,
  first_ts TEXT,
  last_ts TEXT,
  size_bytes INTEGER NOT NULL,
  mtime_ns INTEGER NOT NULL,
  cursor_offset INTEGER NOT NULL,
  cursor_tail_sha256 TEXT,
  partial_line INTEGER NOT NULL DEFAULT 0,
  parser_state_json TEXT NOT NULL,
  last_scan_at TEXT NOT NULL,
  error_code TEXT,
  UNIQUE(root_id, relative_path)
);
CREATE TABLE IF NOT EXISTS usage_observations (
  file_id TEXT NOT NULL REFERENCES source_files(file_id) ON DELETE CASCADE,
  event_id TEXT NOT NULL,
  session_id TEXT NOT NULL,
  vendor TEXT NOT NULL,
  host_os TEXT NOT NULL,
  day_utc TEXT,
  timestamp_utc TEXT,
  model TEXT NOT NULL,
  input_tokens INTEGER NOT NULL DEFAULT 0,
  cached_input_tokens INTEGER NOT NULL DEFAULT 0,
  cache_write_5m_tokens INTEGER NOT NULL DEFAULT 0,
  cache_write_1h_tokens INTEGER NOT NULL DEFAULT 0,
  cache_read_tokens INTEGER NOT NULL DEFAULT 0,
  cache_write_tokens INTEGER NOT NULL DEFAULT 0,
  output_tokens INTEGER NOT NULL DEFAULT 0,
  reasoning_output_tokens INTEGER NOT NULL DEFAULT 0,
  total_snapshot_tokens INTEGER,
  PRIMARY KEY(file_id, event_id)
);
CREATE INDEX IF NOT EXISTS observations_event ON usage_observations(event_id);
CREATE INDEX IF NOT EXISTS observations_session ON usage_observations(vendor, session_id);
CREATE INDEX IF NOT EXISTS observations_day ON usage_observations(day_utc);
CREATE TABLE IF NOT EXISTS sessions (
  session_key TEXT PRIMARY KEY,
  session_id TEXT NOT NULL,
  public_session_id TEXT NOT NULL UNIQUE,
  vendor TEXT NOT NULL,
  host_os TEXT NOT NULL,
  project_id TEXT NOT NULL,
  project_code TEXT NOT NULL,
  public_label TEXT,
  category TEXT NOT NULL,
  raw_cwd TEXT,
  canonical_cwd TEXT,
  first_ts TEXT,
  last_ts TEXT,
  linkage TEXT NOT NULL,
  resolution TEXT NOT NULL,
  models_json TEXT NOT NULL,
  tokens_json TEXT NOT NULL,
  cost_usd REAL NOT NULL,
  unpriced_tokens INTEGER NOT NULL,
  source_count INTEGER NOT NULL,
  candidate_code TEXT,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS projects (
  project_id TEXT PRIMARY KEY,
  project_code TEXT NOT NULL,
  public_label TEXT,
  category TEXT NOT NULL,
  real_name TEXT,
  canonical_path TEXT,
  registered INTEGER NOT NULL,
  first_seen_at TEXT,
  last_seen_at TEXT,
  first_seen_wsl_at TEXT,
  last_seen_wsl_at TEXT,
  first_seen_windows_at TEXT,
  last_seen_windows_at TEXT,
  sessions INTEGER NOT NULL,
  tokens INTEGER NOT NULL,
  cost_usd REAL NOT NULL,
  unpriced_tokens INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS unregistered_candidates (
  candidate_code TEXT PRIMARY KEY,
  canonical_path TEXT,
  sessions INTEGER NOT NULL,
  first_seen_at TEXT,
  last_seen_at TEXT
);
CREATE TABLE IF NOT EXISTS daily_rollups (
  day_utc TEXT NOT NULL,
  project_id TEXT NOT NULL,
  vendor TEXT NOT NULL,
  host_os TEXT NOT NULL,
  sessions INTEGER NOT NULL,
  input_tokens INTEGER NOT NULL,
  cached_input_tokens INTEGER NOT NULL,
  cache_write_5m_tokens INTEGER NOT NULL,
  cache_write_1h_tokens INTEGER NOT NULL,
  cache_read_tokens INTEGER NOT NULL,
  cache_write_tokens INTEGER NOT NULL,
  output_tokens INTEGER NOT NULL,
  reasoning_output_tokens INTEGER NOT NULL,
  cost_usd REAL NOT NULL,
  unpriced_tokens INTEGER NOT NULL,
  PRIMARY KEY(day_utc, project_id, vendor, host_os)
);
CREATE TABLE IF NOT EXISTS loop_rounds (record_id TEXT PRIMARY KEY, record_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS loop_specs (record_id TEXT PRIMARY KEY, record_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS test_runs (record_id TEXT PRIMARY KEY, record_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS publications (record_id TEXT PRIMARY KEY, record_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS incidents (record_id TEXT PRIMARY KEY, record_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS runs (
  run_id INTEGER PRIMARY KEY AUTOINCREMENT,
  started_at TEXT NOT NULL,
  finished_at TEXT,
  mode TEXT NOT NULL,
  status TEXT NOT NULL,
  detail_code TEXT,
  semantic_digest TEXT
);
"""


# Private per-day usage of each managed (receipt-bound) session, kept by the derived rebuild so the
# consumer need not fetch and sort a session's observation rows. De-duplication is the consumer's
# rule: the first row per event_id in file_id order among that session's own rows. A day of ''
# holds rows without a day. Triggers mark a session stale in the same transaction that adds,
# changes or removes one of its observation rows; it is not part of the semantic digest.
MANAGED_TOKEN_COLUMNS = ",\n".join(f"  {column} INTEGER NOT NULL" for column in (
    "input_tokens", "cached_input_tokens", "cache_write_5m_tokens", "cache_write_1h_tokens",
    "cache_read_tokens", "cache_write_tokens", "output_tokens", "reasoning_output_tokens"))
MIGRATION_6 = f"""
CREATE TABLE IF NOT EXISTS managed_usage_sessions (
  vendor TEXT NOT NULL,
  session_id TEXT NOT NULL,
  stale INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY(vendor, session_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS managed_usage_days (
  vendor TEXT NOT NULL,
  session_id TEXT NOT NULL,
  day_utc TEXT NOT NULL,
  events INTEGER NOT NULL,
{MANAGED_TOKEN_COLUMNS},
  latest_timestamp_utc TEXT NOT NULL,
  PRIMARY KEY(vendor, session_id, day_utc)
) WITHOUT ROWID;
-- The ordered receipt read walks this partial index instead of sorting every outcome event.
CREATE INDEX IF NOT EXISTS outcome_events_order ON outcome_events(at, ledger_seq, event_id) WHERE outcome_id IS NOT NULL;
CREATE TRIGGER IF NOT EXISTS managed_usage_mark_insert AFTER INSERT ON usage_observations BEGIN
  UPDATE managed_usage_sessions SET stale=1 WHERE vendor=NEW.vendor AND session_id=NEW.session_id;
END;
CREATE TRIGGER IF NOT EXISTS managed_usage_mark_update AFTER UPDATE ON usage_observations BEGIN
  UPDATE managed_usage_sessions SET stale=1 WHERE (vendor=OLD.vendor AND session_id=OLD.session_id) OR (vendor=NEW.vendor AND session_id=NEW.session_id);
END;
CREATE TRIGGER IF NOT EXISTS managed_usage_mark_delete AFTER DELETE ON usage_observations BEGIN
  UPDATE managed_usage_sessions SET stale=1 WHERE vendor=OLD.vendor AND session_id=OLD.session_id;
END;
"""
MANAGED_SESSIONS_QUERY = "SELECT DISTINCT vendor, native_session_id FROM outcome_events WHERE vendor IS NOT NULL AND native_session_id IS NOT NULL AND outcome_id IS NOT NULL"
MANAGED_ROWS_QUERY = (f"SELECT event_id, day_utc, timestamp_utc, {', '.join(TOKEN_COLUMNS)} FROM usage_observations "
                      "WHERE vendor=? AND session_id=? ORDER BY event_id, file_id")


def managed_usage_days(rows: Iterable[sqlite3.Row]) -> list[dict[str, Any]]:
    """One session's per-day usage from its rows in (event_id, file_id) order: first row per event_id."""
    seen: set[Any] = set()
    days: dict[str, dict[str, Any]] = {}
    for row in rows:
        if row["event_id"] in seen:
            continue
        seen.add(row["event_id"])
        day = days.setdefault(str(row["day_utc"] or ""), {"day": str(row["day_utc"] or ""), "events": 0, "latest": "", **zero_classes()})
        day["events"] += 1
        day["latest"] = max(day["latest"], row["timestamp_utc"] or "")
        add_classes(day, row)
    return [days[key] for key in sorted(days)]


def has_managed_rollup(connection: sqlite3.Connection) -> bool:
    return has_table(connection, "managed_usage_sessions")


# One consumer read, inside its one read transaction, memoizes each pass over the store here so
# every block of the view shares it. Outside a read scope nothing is memoized, so the collector and
# any lone caller read the store exactly as before.
_READS: dict[int, dict[str, Any]] = {}


@contextlib.contextmanager
def read_scope(connection: sqlite3.Connection) -> Iterator[None]:
    """Memoize store passes on ``connection`` until the scope ends; an inner scope shares the outer one."""
    key = id(connection)
    if key in _READS:
        yield
        return
    _READS[key] = {}
    try:
        yield
    finally:
        _READS.pop(key, None)


def read_memo(connection: sqlite3.Connection, key: Any, build: Any) -> Any:
    memo = _READS.get(id(connection))
    if memo is None:
        return build()
    if key not in memo:
        memo[key] = build()
    return memo[key]


def in_read_scope(connection: sqlite3.Connection) -> bool:
    return id(connection) in _READS


def has_table(connection: sqlite3.Connection, name: str) -> bool:
    """Whether the store has table ``name``; inside a read, one catalog read answers every probe."""
    if not in_read_scope(connection):
        return connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone() is not None
    return name in read_memo(connection, "tables", lambda: {str(row[0]) for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")})


def refresh_managed_rollup(connection: sqlite3.Connection) -> dict[str, int]:
    """Recompute every unbuilt or marked managed session and clear its mark; the caller owns the transaction."""
    if not has_managed_rollup(connection):
        return {"built": 0, "removed": 0}
    managed = {(str(row[0]), str(row[1])) for row in connection.execute(MANAGED_SESSIONS_QUERY)}
    state = {(str(row[0]), str(row[1])): int(row[2]) for row in connection.execute("SELECT vendor, session_id, stale FROM managed_usage_sessions")}
    removed = sorted(set(state) - managed)
    for vendor, sid in removed:
        connection.execute("DELETE FROM managed_usage_days WHERE vendor=? AND session_id=?", (vendor, sid))
        connection.execute("DELETE FROM managed_usage_sessions WHERE vendor=? AND session_id=?", (vendor, sid))
    built = 0
    for vendor, sid in sorted(managed):
        if state.get((vendor, sid)) == 0:
            continue
        connection.execute("DELETE FROM managed_usage_days WHERE vendor=? AND session_id=?", (vendor, sid))
        for day in managed_usage_days(connection.execute(MANAGED_ROWS_QUERY, (vendor, sid))):
            connection.execute(
                f"INSERT INTO managed_usage_days(vendor,session_id,day_utc,events,{','.join(TOKEN_COLUMNS)},latest_timestamp_utc) VALUES({','.join('?' * (len(TOKEN_COLUMNS) + 5))})",
                (vendor, sid, day["day"], day["events"], *[day[key] for key in TOKEN_COLUMNS], day["latest"]))
        connection.execute("INSERT INTO managed_usage_sessions(vendor,session_id,stale) VALUES(?,?,0) ON CONFLICT(vendor,session_id) DO UPDATE SET stale=0", (vendor, sid))
        built += 1
    return {"built": built, "removed": len(removed)}


def managed_rollup_counts(connection: sqlite3.Connection) -> dict[str, int] | None:
    """Doctor view: managed sessions whose rollup is built, marked stale, or not built yet."""
    if not has_managed_rollup(connection):
        return None
    managed = {(str(row[0]), str(row[1])) for row in connection.execute(MANAGED_SESSIONS_QUERY)}
    state = {(str(row[0]), str(row[1])): int(row[2]) for row in connection.execute("SELECT vendor, session_id, stale FROM managed_usage_sessions")}
    return {"built": sum(state.get(key) == 0 for key in managed), "marked": sum(state.get(key) == 1 for key in managed),
            "unbuilt": sum(key not in state for key in managed)}


def project_rows(connection: sqlite3.Connection) -> list[sqlite3.Row]:
    """Every project row in table order; a consumer read reads the table once and every reader shares it."""
    return read_memo(connection, "project_rows", lambda: connection.execute("SELECT * FROM projects ORDER BY rowid").fetchall())


def projects_by_cost(connection: sqlite3.Connection) -> list[sqlite3.Row]:
    """``project_rows`` in ``ORDER BY cost_usd DESC, project_id`` order (cost is NOT NULL, project_id the key)."""
    return sorted(project_rows(connection), key=lambda row: (-row["cost_usd"], row["project_id"]))


NEWEST_RUNS_QUERY = ("SELECT run_id, status, detail_code, started_at, finished_at, mode, semantic_digest FROM runs "
                     "WHERE run_id>=COALESCE((SELECT run_id FROM runs WHERE status='success' ORDER BY run_id DESC LIMIT 1), -9223372036854775808) "
                     "ORDER BY run_id DESC")


def newest_runs(connection: sqlite3.Connection) -> dict[str, sqlite3.Row]:
    """The newest run (``any``), newest completed run (``completed``: success or failure) and newest
    successful run (``success``), from one statement: the runs back to that success (all runs when none)."""

    def read() -> dict[str, sqlite3.Row]:
        found: dict[str, sqlite3.Row] = {}
        for row in connection.execute(NEWEST_RUNS_QUERY):
            found.setdefault("any", row)
            if row["status"] in ("success", "failure"):
                found.setdefault("completed", row)
            if row["status"] == "success":
                found.setdefault("success", row)
        return found

    return read_memo(connection, "newest_runs", read)


def session_row(connection: sqlite3.Connection, vendor: Any, session_id: Any, columns: str = "*") -> sqlite3.Row | None:
    """One stored session by its primary key, which the derived rebuild always writes as ``session_key``.

    The column comparison stays in the statement, so a match is exactly the earlier (vendor, session_id) match.
    Inside a read scope each session's whole row is fetched once and serves every caller's columns.
    """
    if vendor is None or session_id is None:
        return None
    if not in_read_scope(connection):
        return connection.execute(f"SELECT {columns} FROM sessions WHERE session_key=? AND vendor=? AND session_id=?",
                                  (session_key(str(vendor), str(session_id)), vendor, session_id)).fetchone()
    rows = read_memo(connection, "session_rows", dict)
    key = (vendor, session_id)
    if key not in rows:
        rows[key] = connection.execute("SELECT * FROM sessions WHERE session_key=? AND vendor=? AND session_id=?",
                                       (session_key(str(vendor), str(session_id)), vendor, session_id)).fetchone()
    return rows[key]


def connect_store(path: Path) -> sqlite3.Connection:
    private_directory(path.parent)
    connection = sqlite3.connect(path, timeout=30)
    os.chmod(path, 0o600)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys=ON")
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=FULL")
    migrate(connection)
    return connection


def migrate(connection: sqlite3.Connection) -> None:
    current = safe_int(connection.execute("PRAGMA user_version").fetchone()[0])
    if current > STORE_SCHEMA_VERSION:
        raise ObservatoryError("store_schema_newer_than_collector")
    if current < 1:
        with connection:
            connection.executescript(MIGRATION_1)
            connection.execute("PRAGMA user_version=1")
            connection.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('schema_version','1')")
    if current < 2:
        import outcomes as receipt_outcomes

        with connection:
            connection.executescript(receipt_outcomes.MIGRATION_2)
            connection.execute("PRAGMA user_version=2")
            connection.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('schema_version','2')")
    if current < 3:
        import portfolio

        with connection:
            connection.executescript(portfolio.MIGRATION_3)
            connection.execute("PRAGMA user_version=3")
            connection.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('schema_version','3')")
    if current < 4:
        import forecasting

        with connection:
            connection.executescript(forecasting.MIGRATION_4)
            connection.execute("PRAGMA user_version=4")
            connection.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('schema_version','4')")
    if current < 5:
        import code_evidence

        with connection:
            connection.executescript(code_evidence.MIGRATION_5)
            connection.execute("PRAGMA user_version=5")
            connection.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('schema_version','5')")
    if current < 6:
        with connection:
            connection.executescript(MIGRATION_6)
            connection.execute("PRAGMA user_version=6")
            connection.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('schema_version','6')")


def store_integrity(connection: sqlite3.Connection) -> str:
    row = connection.execute("PRAGMA quick_check").fetchone()
    return str(row[0]) if row else "missing"


def make_file_id(root_id: str, relative_path: str) -> str:
    return hashlib.sha256(f"{root_id}:{relative_path}".encode()).hexdigest()[:16]


def session_key(vendor: str, session_id: str) -> str:
    return hashlib.sha256(f"{vendor}\x00{session_id}".encode()).hexdigest()


def legacy_cache_path(state_root: Path, vendor: str, root: Path) -> Path:
    root_key = hashlib.sha256(os.path.abspath(str(root)).encode()).hexdigest()[:12]
    return state_root / f"{vendor}-cache-v5-{root_key}.json"


def observation_rows(file_id: str, root: dict[str, Any], record: dict[str, Any]) -> list[tuple[Any, ...]]:
    vendor = root["vendor"]
    host_os = root["host_os"]
    sid = str(record.get("session") or f"file-{file_id}")
    rows: list[tuple[Any, ...]] = []
    if vendor == "anthropic":
        messages = record.get("messages") if isinstance(record.get("messages"), dict) else {}
        for raw_id, raw in messages.items():
            if not isinstance(raw, list) or len(raw) < 7:
                continue
            message_id = str(raw_id)
            unique = message_id if not message_id.startswith("offset-") else f"{file_id}:{message_id}"
            event_id = hashlib.sha256(f"anthropic\x00{unique}".encode()).hexdigest()
            timestamp = raw[7] if len(raw) > 7 and isinstance(raw[7], str) else None
            rows.append(
                (
                    file_id, event_id, sid, vendor, host_os, raw[0] if isinstance(raw[0], str) else None,
                    timestamp, usage.safe_identifier(raw[1]), safe_int(raw[2]), 0, safe_int(raw[3]),
                    safe_int(raw[4]), safe_int(raw[5]), 0, safe_int(raw[6]), 0, None,
                )
            )
    else:
        turns = record.get("turns") if isinstance(record.get("turns"), list) else []
        for index, raw in enumerate(turns):
            if not isinstance(raw, list) or len(raw) < 9:
                continue
            timestamp = raw[1] if isinstance(raw[1], str) else None
            total_snapshot = safe_int(raw[8])
            unique = f"{sid}\x00{timestamp}\x00{total_snapshot}" if timestamp else f"{file_id}\x00{index}\x00{total_snapshot}"
            compaction_id = usage.codex_compaction_id(raw)
            event_id = compaction_id or hashlib.sha256(f"openai\x00{unique}".encode()).hexdigest()
            if compaction_id:
                total_snapshot = None  # the response's raw total is retained in parser state, not a cumulative snapshot
            rows.append(
                (
                    file_id, event_id, sid, vendor, host_os, raw[0] if isinstance(raw[0], str) else None,
                    timestamp, usage.safe_identifier(raw[2]), safe_int(raw[3]), safe_int(raw[4]), 0, 0, 0,
                    safe_int(raw[5]), safe_int(raw[6]), safe_int(raw[7]), total_snapshot,
                )
            )
    return rows


OBSERVATION_INSERT = """
INSERT OR IGNORE INTO usage_observations(
 file_id,event_id,session_id,vendor,host_os,day_utc,timestamp_utc,model,
 input_tokens,cached_input_tokens,cache_write_5m_tokens,cache_write_1h_tokens,
 cache_read_tokens,cache_write_tokens,output_tokens,reasoning_output_tokens,total_snapshot_tokens
) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
"""


def upsert_source_file(
    connection: sqlite3.Connection,
    root: dict[str, Any],
    relative: str,
    record: dict[str, Any],
    observed_at: str,
    error_code: str | None = None,
) -> str:
    file_id = make_file_id(root["root_id"], relative)
    models = usage.model_totals_from_messages(record.get("messages", {})) if root["vendor"] == "anthropic" else usage.model_totals_from_turns(record.get("turns", []))
    model = next(iter(models)) if len(models) == 1 else "mixed" if models else "unknown"
    connection.execute(
        """
        INSERT INTO source_files(
          file_id,root_id,relative_path,vendor,host_os,session_id,raw_cwd,observed_model,
          first_ts,last_ts,size_bytes,mtime_ns,cursor_offset,cursor_tail_sha256,partial_line,
          parser_state_json,last_scan_at,error_code
        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(file_id) DO UPDATE SET
          session_id=excluded.session_id,raw_cwd=excluded.raw_cwd,observed_model=excluded.observed_model,
          first_ts=excluded.first_ts,last_ts=excluded.last_ts,size_bytes=excluded.size_bytes,
          mtime_ns=excluded.mtime_ns,cursor_offset=excluded.cursor_offset,
          cursor_tail_sha256=excluded.cursor_tail_sha256,partial_line=excluded.partial_line,
          parser_state_json=excluded.parser_state_json,last_scan_at=excluded.last_scan_at,error_code=excluded.error_code
        """,
        (
            file_id, root["root_id"], relative, root["vendor"], root["host_os"],
            str(record.get("session") or f"file-{file_id}"), record.get("cwd"), model,
            record.get("first_ts"), record.get("last_ts"), safe_int(record.get("size")),
            safe_int(record.get("mtime_ns")), safe_int(record.get("offset")), record.get("cursor_tail_sha256"),
            int(bool(record.get("partial_line"))), json_text(record), observed_at, error_code,
        ),
    )
    connection.execute("DELETE FROM usage_observations WHERE file_id=?", (file_id,))
    rows = observation_rows(file_id, root, record)
    if rows:
        connection.executemany(OBSERVATION_INSERT, rows)
    return file_id


PRUNED_SOURCE_TABLES = ("signal_files", "signal_turns", "signal_sessions", "signal_timing_turns")


def preserve_pruned_sources(canonical: Path, target: sqlite3.Connection, roots: list[dict[str, Any]]) -> int:
    """Carry forward retained rows whose provider transcript no longer exists.

    Providers prune their own transcripts, so the canonical store can be the only
    retained copy of that metadata. A rebuild re-reads every present transcript
    from source and copies only rows for files that are gone; it never copies a
    present file's row, so a real re-read still replaces it. Rows keep their
    original parser state and the scan reports them as ``missing_cached``.
    """
    if not canonical.is_file():
        return 0
    by_root = {root["root_id"]: Path(root["path"]) for root in roots}
    source = sqlite3.connect(f"file:{canonical}?mode=ro", uri=True)
    copied = 0
    try:
        tables = {str(row[0]) for row in source.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not {"source_files", "usage_observations"} <= tables:
            return 0
        file_columns = [str(row[1]) for row in source.execute("PRAGMA table_info(source_files)")]
        target_file_columns = {str(row[1]) for row in target.execute("PRAGMA table_info(source_files)")}
        observation_columns = [str(row[1]) for row in source.execute("PRAGMA table_info(usage_observations)")]
        target_observation_columns = {str(row[1]) for row in target.execute("PRAGMA table_info(usage_observations)")}
        if not set(file_columns) <= target_file_columns or not set(observation_columns) <= target_observation_columns:
            raise ObservatoryError("rebuild_preservation_schema_mismatch")
        pruned: list[str] = []
        for file_id, root_id, relative in source.execute("SELECT file_id, root_id, relative_path FROM source_files"):
            base = by_root.get(str(root_id))
            if base is None or not base.is_dir():
                # An unconfigured or unavailable root is not evidence of pruning;
                # the rebuild already names those roots, and the canonical store
                # stays untouched until the rebuilt one passes integrity.
                continue
            if not (base / str(relative)).is_file():
                pruned.append(str(file_id))
        file_list = ",".join(file_columns)
        observation_list = ",".join(observation_columns)
        file_marks = ",".join("?" for _ in file_columns)
        observation_marks = ",".join("?" for _ in observation_columns)
        with target:
            if pruned:
                # source_files references its root row; the scan updates it later.
                for root_id, base in by_root.items():
                    root = next(item for item in roots if item["root_id"] == root_id)
                    target.execute(
                        "INSERT OR IGNORE INTO source_roots(root_id,vendor,host_os,root_path,status) VALUES(?,?,?,?,?)",
                        (root_id, root["vendor"], root["host_os"], str(base), "unknown"),
                    )
            for start in range(0, len(pruned), 500):
                chunk = pruned[start : start + 500]
                marks = ",".join("?" for _ in chunk)
                rows = source.execute(f"SELECT {file_list} FROM source_files WHERE file_id IN ({marks})", chunk).fetchall()
                target.executemany(f"INSERT OR IGNORE INTO source_files({file_list}) VALUES({file_marks})", rows)
                observations = source.execute(
                    f"SELECT {observation_list} FROM usage_observations WHERE file_id IN ({marks})", chunk
                ).fetchall()
                target.executemany(
                    f"INSERT OR IGNORE INTO usage_observations({observation_list}) VALUES({observation_marks})", observations
                )
                for table in PRUNED_SOURCE_TABLES:
                    if table not in tables:
                        continue
                    import signals

                    signals.ensure_schema(target)
                    columns = [str(row[1]) for row in source.execute(f"PRAGMA table_info({table})")]
                    names = ",".join(columns)
                    values = source.execute(f"SELECT {names} FROM {table} WHERE file_id IN ({marks})", chunk).fetchall()
                    target.executemany(
                        f"INSERT OR IGNORE INTO {table}({names}) VALUES({','.join('?' for _ in columns)})", values
                    )
                copied += len(rows)
    finally:
        source.close()
    return copied


def import_legacy_cache(connection: sqlite3.Connection, root: dict[str, Any], state_root: Path, observed_at: str) -> int:
    marker = f"legacy_import:{root['root_id']}"
    if connection.execute("SELECT 1 FROM meta WHERE key=?", (marker,)).fetchone():
        return 0
    if connection.execute("SELECT 1 FROM source_files WHERE root_id=? LIMIT 1", (root["root_id"],)).fetchone():
        connection.execute("INSERT OR REPLACE INTO meta(key,value) VALUES(?,?)", (marker, "not_needed"))
        return 0
    path = legacy_cache_path(state_root, root["vendor"], root["path"])
    value = read_json(path)
    files = value.get("files") if value.get("cache_version") == 5 and isinstance(value.get("files"), dict) else {}
    imported = 0
    root_abs = os.path.abspath(str(root["path"]))
    for raw_path, record in files.items():
        if not isinstance(record, dict):
            continue
        try:
            relative = os.path.relpath(os.path.abspath(str(raw_path)), root_abs)
        except (TypeError, ValueError):
            continue
        if relative.startswith(".."):
            continue
        upsert_source_file(connection, root, relative.replace(os.sep, "/"), record, observed_at)
        imported += 1
    connection.execute("INSERT OR REPLACE INTO meta(key,value) VALUES(?,?)", (marker, str(imported)))
    return imported


def _known_claude_metadata(paths: list[Path], metadata: dict[Path, os.stat_result] | None) -> list[Path]:
    # 9P metadata round trips dominate a serial pass. Keep at most eight reads
    # active and 64 queued, all metadata-only, within this finite collection.
    def observe(path):
        try:
            value = path.stat()
        except OSError as error:
            if error.errno in (errno.ENOENT, errno.ENOTDIR, errno.EBADF, errno.ELOOP):
                return path, None
            raise
        return path, value if stat.S_ISREG(value.st_mode) else None

    selected = []
    workers = ThreadPoolExecutor(max_workers=8, thread_name_prefix="claude-metadata")
    complete = False
    try:
        for start in range(0, len(paths), 64):
            for path, value in workers.map(observe, paths[start:start + 64]):
                if value is not None:
                    selected.append(path)
                    if metadata is not None:
                        metadata[path] = value
        complete = True
        return selected
    finally:
        # A root deadline cancels queued reads; in-flight reads cannot publish
        # anything, open a transcript, or advance the discovery marker.
        workers.shutdown(wait=complete, cancel_futures=True)


def enumerate_files(connection: sqlite3.Connection, root: dict[str, Any], now: dt.datetime, rebuild: bool,
                    *, metadata: dict[Path, os.stat_result] | None = None) -> tuple[list[Path], str]:
    base: Path = root["path"]
    if root["root_id"] == "windows_claude" and not rebuild:
        # Claude uses project directories, not Codex's dated partitions. Refresh
        # known transcripts each tick and discover new files every half hour.
        marker = connection.execute("SELECT value FROM meta WHERE key=?",
                                    ("claude_discovery:" + root["root_id"],)).fetchone()
        try:
            previous = dt.datetime.fromisoformat(marker[0]) if marker else None
            recent = previous is not None and 0 <= (now - previous).total_seconds() < cadence.WINDOWS_CLAUDE_DISCOVERY_MINUTES * 60
        except (ValueError, TypeError):
            recent = False
        known_paths = [base / str(row[0]) for row in connection.execute(
            "SELECT relative_path FROM source_files WHERE root_id=?", (root["root_id"],))]
        if recent and known_paths:
            return _known_claude_metadata(sorted(known_paths), metadata), "known_claude_paths"
        return sorted(base.rglob("*.jsonl")), "periodic_claude_discovery"
    if root["vendor"] != "openai" or rebuild:
        return sorted(base.rglob("*.jsonl")), "full_tree"
    known = safe_int(connection.execute("SELECT count(*) FROM source_files WHERE root_id=?", (root["root_id"],)).fetchone()[0])
    if not known:
        return sorted(base.rglob("*.jsonl")), "full_tree"
    selected: set[Path] = set()
    for row in connection.execute("SELECT relative_path FROM source_files WHERE root_id=?", (root["root_id"],)):
        selected.add(base / str(row[0]))
    for delta in range(-2, 2):
        day = (now.date() + dt.timedelta(days=delta))
        partition = base / f"{day.year:04d}" / f"{day.month:02d}" / f"{day.day:02d}"
        if partition.is_dir():
            selected.update(partition.rglob("*.jsonl"))
    return sorted(path for path in selected if path.is_file()), "known_plus_four_day_partitions"


def scan_one_root(
    connection: sqlite3.Connection,
    root: dict[str, Any],
    state_root: Path,
    now: dt.datetime,
    *,
    rebuild: bool = False,
    allow_legacy_import: bool = True,
    fault_after_files: int | None = None,
) -> dict[str, Any]:
    observed_at = iso(now) or ""
    base: Path = root["path"]
    connection.execute(
        "INSERT OR IGNORE INTO source_roots(root_id,vendor,host_os,root_path,status) VALUES(?,?,?,?,?)",
        (root["root_id"], root["vendor"], root["host_os"], str(base), "unknown"),
    )
    if not base.is_dir():
        with connection:
            connection.execute(
                "UPDATE source_roots SET status='absent',last_scan_at=?,detail_code='root_unavailable',scan_seconds=0 WHERE root_id=?",
                (observed_at, root["root_id"]),
            )
        return {"root_id": root["root_id"], "status": "absent", "files": 0, "changed": 0, "reused": 0, "strategy": "unavailable", "seconds": 0.0}

    started = time.monotonic()
    prior_count = safe_int(connection.execute("SELECT count(*) FROM source_files WHERE root_id=?", (root["root_id"],)).fetchone()[0])
    timeout = root["backfill_timeout_seconds"] if not prior_count or rebuild else root["incremental_timeout_seconds"]
    imported = 0
    changed = reused = partial = errors = resets = 0
    seen: set[str] = set()
    strategy = "full_tree"
    try:
        with usage.scan_time_budget(timeout), connection:
            if allow_legacy_import and not rebuild:
                imported = import_legacy_cache(connection, root, state_root, observed_at)
            metadata: dict[Path, os.stat_result] = {}
            files, strategy = enumerate_files(connection, root, now, rebuild, metadata=metadata)
            for index, path in enumerate(files, 1):
                try:
                    relative = str(path.relative_to(base)).replace(os.sep, "/")
                except ValueError:
                    errors += 1
                    continue
                seen.add(relative)
                file_id = make_file_id(root["root_id"], relative)
                row = connection.execute("SELECT parser_state_json FROM source_files WHERE file_id=?", (file_id,)).fetchone()
                prior: dict[str, Any] = {}
                if row:
                    try:
                        candidate = json.loads(row[0])
                        prior = candidate if isinstance(candidate, dict) else {}
                    except json.JSONDecodeError:
                        resets += 1
                try:
                    if root["vendor"] == "anthropic":
                        observed = metadata.get(path)
                        if (observed is not None and prior.get("size") == observed.st_size
                                and prior.get("mtime_ns") == observed.st_mtime_ns):
                            # The original parser has this same unchanged-file
                            # return. Reuse this tick's fresh metadata instead of
                            # a second serial 9P stat; never cache across ticks.
                            record, did_change, reset = prior, False, None
                        else:
                            record, did_change, reset = usage.scan_claude_file(path, prior, set())
                    else:
                        hinted, requested = usage.requested_for_codex_path(path, {})
                        record, did_change, reset = usage.scan_codex_file(path, prior, requested, hinted)
                except (OSError, ValueError, TypeError, json.JSONDecodeError):
                    errors += 1
                    continue
                if did_change or not row:
                    upsert_source_file(connection, root, relative, record, observed_at)
                    changed += 1
                else:
                    reused += 1
                    connection.execute("UPDATE source_files SET last_scan_at=?,error_code=NULL WHERE file_id=?", (observed_at, file_id))
                partial += int(bool(record.get("partial_line") or record.get("unmatched_compactions")))
                resets += int(bool(reset))
                if fault_after_files is not None and index >= fault_after_files:
                    raise ObservatoryError("injected_interrupted_transaction")
            known_rows = connection.execute("SELECT relative_path FROM source_files WHERE root_id=?", (root["root_id"],)).fetchall()
            missing = sum(str(row[0]) not in seen for row in known_rows) if strategy in ("full_tree", "periodic_claude_discovery") else 0
            if root["root_id"] == "windows_claude" and strategy in ("full_tree", "periodic_claude_discovery") and not errors:
                # Same transaction as the parsed files: an interrupted scan must
                # not defer the next complete discovery.
                connection.execute("INSERT OR REPLACE INTO meta(key,value) VALUES(?,?)",
                                   ("claude_discovery:" + root["root_id"], observed_at))
            status = "partial" if errors or partial or missing or resets else "ok"
            seconds = time.monotonic() - started
            connection.execute(
                """
                UPDATE source_roots SET root_path=?,status=?,last_scan_at=?,last_success_at=?,files_seen=?,
                  files_changed=?,files_reused=?,missing_cached=?,partial_files=?,error_files=?,scan_seconds=?,strategy=?,detail_code=?
                WHERE root_id=?
                """,
                (
                    str(base), status, observed_at, observed_at, len(files), changed, reused, missing, partial,
                    errors, seconds, strategy, "cursor_reset" if resets else "ok", root["root_id"],
                ),
            )
    except usage.ScanTimeout:
        seconds = time.monotonic() - started
        with connection:
            connection.execute(
                "UPDATE source_roots SET status='timeout',last_scan_at=?,scan_seconds=?,strategy=?,detail_code='source_timeout_cached_last_good' WHERE root_id=?",
                (observed_at, seconds, strategy, root["root_id"]),
            )
        return {"root_id": root["root_id"], "status": "timeout", "files": prior_count, "changed": 0, "reused": prior_count, "strategy": strategy, "seconds": rounded(seconds, 3), "imported": 0}
    return {
        "root_id": root["root_id"], "status": status, "files": len(files), "changed": changed,
        "reused": reused, "strategy": strategy, "seconds": rounded(seconds, 3), "imported": imported,
        "partial": partial, "errors": errors, "cursor_resets": resets, "missing_cached": missing,
    }


DEDUP_QUERY = """
SELECT * FROM (
  SELECT o.*, f.raw_cwd, f.relative_path, f.first_ts AS file_first_ts, f.last_ts AS file_last_ts, f.root_id AS source_root_id,
         row_number() OVER (PARTITION BY o.event_id ORDER BY o.file_id) AS duplicate_rank
  FROM usage_observations o JOIN source_files f ON f.file_id=o.file_id
) WHERE duplicate_rank=1
ORDER BY vendor, session_id, day_utc, timestamp_utc, event_id
"""


def zero_classes() -> dict[str, int]:
    return {key: 0 for key in TOKEN_COLUMNS}


def add_classes(target: dict[str, int], row: sqlite3.Row | dict[str, Any]) -> None:
    for key in TOKEN_COLUMNS:
        target[key] += safe_int(row[key])


def vendor_classes(vendor: str, values: dict[str, int]) -> dict[str, int]:
    if vendor == "anthropic":
        return {
            "input_tokens": values["input_tokens"],
            "cache_write_5m_tokens": values["cache_write_5m_tokens"],
            "cache_write_1h_tokens": values["cache_write_1h_tokens"],
            "cache_read_tokens": values["cache_read_tokens"],
            "output_tokens": values["output_tokens"],
        }
    return {
        "input_tokens": values["input_tokens"],
        "cached_input_tokens": values["cached_input_tokens"],
        "cache_write_tokens": values["cache_write_tokens"],
        "output_tokens": values["output_tokens"],
        "reasoning_output_tokens": values["reasoning_output_tokens"],
    }


def price_observations(vendor: str, rows: list[sqlite3.Row], prices: dict[str, Any]) -> tuple[float, int, dict[str, int], list[str]]:
    totals = zero_classes()
    by_model: dict[str, dict[str, int]] = collections.defaultdict(zero_classes)
    for row in rows:
        add_classes(totals, row)
        add_classes(by_model[str(row["model"])], row)
    dollars = 0.0
    unpriced = 0
    for model, values in by_model.items():
        classes = vendor_classes(vendor, values)
        turns = None
        if vendor == "openai":
            turns = [
                {key: safe_int(row[key]) for key in usage.OPENAI_KEYS}
                for row in rows if str(row["model"]) == model
            ]
        priced = usage.price_tokens(vendor, model, classes, prices, turns) if vendor in TRANSCRIPT_VENDORS else {"usd": 0.0, "priced_tokens": 0, "unpriced_tokens": usage.token_total(vendor, classes)}
        dollars += float(priced["usd"])
        unpriced += safe_int(priced["unpriced_tokens"])
    return rounded(dollars) or 0.0, unpriced, totals, sorted(by_model)


def min_text(values: Iterable[str | None]) -> str | None:
    clean = [value for value in values if value]
    return min(clean) if clean else None


def max_text(values: Iterable[str | None]) -> str | None:
    clean = [value for value in values if value]
    return max(clean) if clean else None


def regenerate_derived(
    connection: sqlite3.Connection,
    registry: dict[str, Any],
    salt: str,
    prices: dict[str, Any],
    now: dt.datetime,
) -> tuple[list[sqlite3.Row], dict[tuple[str, str], dict[str, Any]]]:
    rows = connection.execute(DEDUP_QUERY).fetchall()
    groups: dict[tuple[str, str], list[sqlite3.Row]] = collections.defaultdict(list)
    for row in rows:
        groups[(str(row["vendor"]), str(row["session_id"]))].append(row)
    observed_at = iso(now) or ""
    spans: dict[tuple[str, str], tuple[str | None, str, str | None, str | None]] = {}
    for (vendor, sid), items in groups.items():
        raw_cwd = next((str(item["raw_cwd"]) for item in items if item["raw_cwd"]), None)
        relative = next((str(item["relative_path"]) for item in items if item["relative_path"]), "")
        first = min_text([str(item["timestamp_utc"]) if item["timestamp_utc"] else None for item in items] + [str(item["file_first_ts"]) if item["file_first_ts"] else None for item in items])
        last = max_text([str(item["timestamp_utc"]) if item["timestamp_utc"] else None for item in items] + [str(item["file_last_ts"]) if item["file_last_ts"] else None for item in items])
        spans[(vendor, sid)] = (raw_cwd, relative, first, last)
    with connection:
        connection.execute("DELETE FROM sessions")
        connection.execute("DELETE FROM projects")
        connection.execute("DELETE FROM unregistered_candidates")
        connection.execute("DELETE FROM daily_rollups")
        filing, link_issues = prepare_filing(
            connection, registry, salt,
            [(session_key(vendor, sid), canonicalize_path(span[0]), span[3]) for (vendor, sid), span in sorted(spans.items())], now)
        connection.execute("DELETE FROM session_link_issues")
        connection.executemany("INSERT INTO session_link_issues VALUES(?,?)", sorted(link_issues.items()))
        connection.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('filing_registry_ids',?)", (json_text(sorted(
            {str(mapping["project_id"]) for mapping in registry.get("mappings", [])} | set(registry.get("public", {})))),))
        session_resolutions: dict[tuple[str, str], dict[str, Any]] = {}
        for (vendor, sid), items in sorted(groups.items()):
            raw_cwd, relative, first, last = spans[(vendor, sid)]
            resolution = resolve_project(raw_cwd, relative, filing, salt)
            cost, unpriced, classes, models = price_observations(vendor, items, prices)
            host_os = str(items[0]["host_os"])
            skey = session_key(vendor, sid)
            source_count = len({str(item["file_id"]) for item in items})
            linkage = "correlated" if resolution["registered"] and resolution["project_id"] not in BUCKET_IDS else "unattributed"
            connection.execute(
                """
                INSERT INTO sessions VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    skey, sid, public_session_id(vendor, sid), vendor, host_os, resolution["project_id"],
                    resolution["project_code"], resolution["public_label"], resolution["category"], raw_cwd,
                    resolution["canonical_path"], first, last, linkage, resolution["resolution"], json_text(models),
                    json_text(classes), cost, unpriced, source_count, resolution["candidate_code"], observed_at,
                ),
            )
            session_resolutions[(vendor, sid)] = resolution

        candidate_groups: dict[str, list[sqlite3.Row]] = collections.defaultdict(list)
        for row in connection.execute("SELECT * FROM sessions WHERE candidate_code IS NOT NULL"):
            candidate_groups[str(row["candidate_code"])].append(row)
        for code, items in sorted(candidate_groups.items()):
            connection.execute(
                "INSERT INTO unregistered_candidates VALUES(?,?,?,?,?)",
                (
                    code, next((item["canonical_cwd"] for item in items if item["canonical_cwd"]), None), len(items),
                    min_text([item["first_ts"] for item in items]), max_text([item["last_ts"] for item in items]),
                ),
            )

        project_groups: dict[str, list[sqlite3.Row]] = collections.defaultdict(list)
        for row in connection.execute("SELECT * FROM sessions ORDER BY project_id,session_key"):
            project_groups[str(row["project_id"])].append(row)
        for pid, items in sorted(project_groups.items()):
            public_row = registry["public"].get(pid, {})
            canonical = next((item["canonical_cwd"] for item in items if item["canonical_cwd"]), None)
            real_name = next((mapping["real_name"] for mapping in registry["mappings"] if mapping["project_id"] == pid), None)
            by_host = {host: [item for item in items if item["host_os"] == host] for host in sorted(HOST_OSES)}
            connection.execute(
                """INSERT INTO projects VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    pid, str(items[0]["project_code"]), public_row.get("public_label") or items[0]["public_label"],
                    public_row.get("category") or items[0]["category"], real_name, canonical,
                    int(all(item["resolution"] not in {"unregistered_cwd", "cwd_unavailable"} for item in items)),
                    min_text([item["first_ts"] for item in items]), max_text([item["last_ts"] for item in items]),
                    min_text([item["first_ts"] for item in by_host["wsl"]]), max_text([item["last_ts"] for item in by_host["wsl"]]),
                    min_text([item["first_ts"] for item in by_host["windows"]]), max_text([item["last_ts"] for item in by_host["windows"]]),
                    len(items), sum(usage.token_total(str(item["vendor"]), vendor_classes(str(item["vendor"]), json.loads(item["tokens_json"]))) for item in items),
                    rounded(sum(float(item["cost_usd"]) for item in items)) or 0.0,
                    sum(safe_int(item["unpriced_tokens"]) for item in items),
                ),
            )

        daily_groups: dict[tuple[str, str, str, str], list[sqlite3.Row]] = collections.defaultdict(list)
        sessions_seen: dict[tuple[str, str, str, str], set[str]] = collections.defaultdict(set)
        for row in rows:
            day = str(row["day_utc"] or "")
            if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
                continue
            resolution = session_resolutions[(str(row["vendor"]), str(row["session_id"]))]
            key = (day, resolution["project_id"], str(row["vendor"]), str(row["host_os"]))
            daily_groups[key].append(row)
            sessions_seen[key].add(str(row["session_id"]))
        for (day, pid, vendor, host_os), items in sorted(daily_groups.items()):
            cost, unpriced, classes, _models = price_observations(vendor, items, prices)
            connection.execute(
                """INSERT INTO daily_rollups VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    day, pid, vendor, host_os, len(sessions_seen[(day, pid, vendor, host_os)]),
                    *[classes[key] for key in TOKEN_COLUMNS], cost, unpriced,
                ),
            )
        record_activity(connection, now)
        refresh_managed_rollup(connection)
    return rows, session_resolutions


def loop_source_served(snapshot: dict[str, Any]) -> bool:
    """True unless the snapshot names the retired suite_state source as unavailable and uncached.

    A snapshot without a ``sources`` block (fixtures, the standalone CLI) is treated as live.
    """

    sources = snapshot.get("sources") if isinstance(snapshot.get("sources"), dict) else {}
    suite = sources.get("suite_state") if isinstance(sources.get("suite_state"), dict) else None
    if suite is None:
        return True
    return bool(suite.get("available")) or suite.get("status") == "historical"


def ingest_loop_snapshot(connection: sqlite3.Connection, snapshot: dict[str, Any]) -> None:
    if not loop_source_served(snapshot):
        return  # retired loop history stays as last ingested; the public datasets never shrink to zero
    metrics = snapshot.get("metrics") if isinstance(snapshot.get("metrics"), dict) else {}
    ledger = metrics.get("ledger") if isinstance(metrics.get("ledger"), dict) else {}
    rounds = ledger.get("rounds") if isinstance(ledger.get("rounds"), list) else []
    specs = ledger.get("specs") if isinstance(ledger.get("specs"), list) else []
    tests = metrics.get("tests") if isinstance(metrics.get("tests"), dict) else {}
    efficacy = metrics.get("efficacy") if isinstance(metrics.get("efficacy"), dict) else {}
    errors = metrics.get("errors") if isinstance(metrics.get("errors"), dict) else {}
    with connection:
        connection.execute("DELETE FROM loop_rounds")
        connection.execute("DELETE FROM loop_specs")
        connection.execute("DELETE FROM test_runs")
        connection.execute("DELETE FROM publications")
        connection.execute("DELETE FROM incidents")
        for row in rounds:
            if not isinstance(row, dict):
                continue
            record_id = f"{row.get('spec','unknown')}:{safe_int(row.get('round'))}"
            connection.execute("INSERT OR REPLACE INTO loop_rounds VALUES(?,?)", (record_id, json_text(row)))
        for row in specs:
            if not isinstance(row, dict):
                continue
            record_id = str(row.get("spec") or row.get("feature") or "unknown")
            connection.execute("INSERT OR REPLACE INTO loop_specs VALUES(?,?)", (record_id, json_text(row)))
        history = tests.get("history") if isinstance(tests.get("history"), list) else []
        if isinstance(tests.get("latest"), dict):
            history = [*history, tests["latest"]]
        for index, row in enumerate(history):
            if isinstance(row, dict):
                record_id = str(row.get("hash") or row.get("timestamp") or f"test-{index}")
                connection.execute("INSERT OR REPLACE INTO test_runs VALUES(?,?)", (record_id, json_text(row)))
        connection.execute("INSERT INTO publications VALUES(?,?)", ("loop-publications", json_text({"accepted": efficacy.get("accepted_rows"), "publications": efficacy.get("publications"), "deploys": efficacy.get("deploys")})))
        connection.execute("INSERT INTO incidents VALUES(?,?)", ("loop-errors", json_text({"proof_failures": errors.get("proof_failures"), "incidents": errors.get("incidents")})))
        headline = {
            "accepted_rows": metrics.get("overview", {}).get("accepted_rows"),
            "judge_rounds": metrics.get("overview", {}).get("judge_rounds"),
            "judge_acceptance_rate": metrics.get("overview", {}).get("judge_acceptance_rate"),
            "accepted_features": metrics.get("worth", {}).get("accepted_features"),
            "latest_test": tests.get("latest"),
        }
        connection.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('loop_headline',?)", (json_text(headline),))


def stable_table_rows(connection: sqlite3.Connection, table: str, columns: str) -> list[list[Any]]:
    return [list(row) for row in connection.execute(f"SELECT {columns} FROM {table} ORDER BY 1,2")]


def semantic_digest(connection: sqlite3.Connection) -> str:
    payload = {
        "sessions": stable_table_rows(connection, "sessions", "session_key,vendor,host_os,project_id,first_ts,last_ts,models_json,tokens_json,cost_usd,unpriced_tokens"),
        "projects": stable_table_rows(connection, "projects", "project_id,project_code,public_label,category,first_seen_at,last_seen_at,sessions,tokens,cost_usd,unpriced_tokens"),
        "days": stable_table_rows(connection, "daily_rollups", "day_utc,project_id,vendor,host_os,sessions,input_tokens,cached_input_tokens,cache_write_5m_tokens,cache_write_1h_tokens,cache_read_tokens,cache_write_tokens,output_tokens,reasoning_output_tokens,cost_usd,unpriced_tokens"),
        "rounds": stable_table_rows(connection, "loop_rounds", "record_id,record_json"),
        "specs": stable_table_rows(connection, "loop_specs", "record_id,record_json"),
        "tests": stable_table_rows(connection, "test_runs", "record_id,record_json"),
        "outcomes": stable_table_rows(connection, "outcome_events", "event_id,evidence_digest,record_json"),
        "code_changes": stable_table_rows(connection, "code_observations", "change_id,at,files_changed,insertions,deletions")
        if connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='code_observations'").fetchone() else [],
    }
    return hashlib.sha256(json_text(payload).encode()).hexdigest()


def source_root_rows(connection: sqlite3.Connection) -> list[sqlite3.Row]:
    """Every source root in root_id order; a consumer read reads the table once and every reader shares it."""
    return read_memo(connection, "source_root_rows", lambda: connection.execute("SELECT * FROM source_roots ORDER BY root_id").fetchall())


def _summary_roots(connection: sqlite3.Connection) -> list[dict[str, Any]]:
    roots = []
    for row in source_root_rows(connection):
        roots.append(
            {
                "root_id": row["root_id"], "vendor": row["vendor"], "host_os": row["host_os"],
                "status": row["status"], "last_scan_at": row["last_scan_at"], "last_success_at": row["last_success_at"],
                "files": row["files_seen"], "files_changed": row["files_changed"], "files_reused": row["files_reused"],
                "missing_cached": row["missing_cached"], "partial_files": row["partial_files"], "error_files": row["error_files"],
                "scan_seconds": rounded(row["scan_seconds"]), "strategy": row["strategy"], "detail": row["detail_code"],
            }
        )
    return roots


def economics_summary(connection: sqlite3.Connection) -> dict[str, Any]:
    """The public-summary fields the economics report reads (source roots and project identities).

    A read-only consumer rebuilds economics from this subset; the full ``public_summary`` also
    computes activity hours, store integrity and the semantic digest, which that report never reads.
    """
    return {"source_roots": _summary_roots(connection), "projects": [
        {"project_id": row["public_label"] or row["project_code"], "project_code": row["project_code"], "public_label": row["public_label"], "category": row["category"]}
        for row in projects_by_cost(connection)]}


def public_summary(connection: sqlite3.Connection) -> dict[str, Any]:
    roots = _summary_roots(connection)
    by_vendor: dict[str, Any] = {}
    for vendor in sorted(VENDORS):
        rows = connection.execute("SELECT * FROM sessions WHERE vendor=?", (vendor,)).fetchall()
        by_vendor[vendor] = {
            "sessions": len(rows),
            "tokens": sum(usage.token_total(vendor, vendor_classes(vendor, json.loads(row["tokens_json"]))) for row in rows),
            "cost_usd": rounded(sum(float(row["cost_usd"]) for row in rows)) or 0.0,
            "unpriced_tokens": sum(safe_int(row["unpriced_tokens"]) for row in rows),
        }
    by_host: dict[str, Any] = {}
    for host in sorted(HOST_OSES):
        rows = connection.execute("SELECT * FROM sessions WHERE host_os=?", (host,)).fetchall()
        by_host[host] = {
            "sessions": len(rows),
            "tokens": sum(usage.token_total(str(row["vendor"]), vendor_classes(str(row["vendor"]), json.loads(row["tokens_json"]))) for row in rows),
            "cost_usd": rounded(sum(float(row["cost_usd"]) for row in rows)) or 0.0,
        }
    by_model: dict[str, dict[str, Any]] = {}
    for row in connection.execute("SELECT vendor,models_json,tokens_json,cost_usd,unpriced_tokens FROM sessions"):
        models = json.loads(row["models_json"])
        model = str(models[0]) if len(models) == 1 else "mixed" if models else "unknown"
        item = by_model.setdefault(model, {"sessions": 0, "tokens": 0, "cost_usd": 0.0, "unpriced_tokens": 0})
        item["sessions"] += 1
        item["tokens"] += usage.token_total(str(row["vendor"]), vendor_classes(str(row["vendor"]), json.loads(row["tokens_json"])))
        item["cost_usd"] += float(row["cost_usd"])
        item["unpriced_tokens"] += safe_int(row["unpriced_tokens"])
    for item in by_model.values():
        item["cost_usd"] = rounded(float(item["cost_usd"])) or 0.0
    projects = []
    for row in connection.execute("SELECT * FROM projects ORDER BY cost_usd DESC,project_id"):
        vendor_split: dict[str, dict[str, Any]] = {}
        host_split: dict[str, dict[str, Any]] = {}
        for vendor in sorted(VENDORS):
            sessions = connection.execute("SELECT * FROM sessions WHERE project_id=? AND vendor=?", (row["project_id"], vendor)).fetchall()
            vendor_split[vendor] = {
                "sessions": len(sessions),
                "tokens": sum(usage.token_total(vendor, vendor_classes(vendor, json.loads(item["tokens_json"]))) for item in sessions),
                "cost_usd": rounded(sum(float(item["cost_usd"]) for item in sessions)) or 0.0,
                "unpriced_tokens": sum(safe_int(item["unpriced_tokens"]) for item in sessions),
            }
        for host in sorted(HOST_OSES):
            sessions = connection.execute("SELECT * FROM sessions WHERE project_id=? AND host_os=?", (row["project_id"], host)).fetchall()
            host_split[host] = {
                "sessions": len(sessions),
                "tokens": sum(usage.token_total(str(item["vendor"]), vendor_classes(str(item["vendor"]), json.loads(item["tokens_json"]))) for item in sessions),
                "cost_usd": rounded(sum(float(item["cost_usd"]) for item in sessions)) or 0.0,
            }
        projects.append(
            {
                "project_id": row["public_label"] or row["project_code"],
                "project_code": row["project_code"],
                "public_label": row["public_label"],
                "category": row["category"],
                "sessions": row["sessions"], "tokens": row["tokens"], "cost_usd": rounded(row["cost_usd"]) or 0.0,
                "unpriced_tokens": row["unpriced_tokens"], "first_seen_at": row["first_seen_at"], "last_seen_at": row["last_seen_at"],
                "by_vendor": vendor_split,
                "by_host_os": host_split,
                "per_os": {
                    "wsl": {"first_seen_at": row["first_seen_wsl_at"], "last_seen_at": row["last_seen_wsl_at"]},
                    "windows": {"first_seen_at": row["first_seen_windows_at"], "last_seen_at": row["last_seen_windows_at"]},
                },
            }
        )
    candidates = [row[0] for row in connection.execute("SELECT candidate_code FROM unregistered_candidates ORDER BY candidate_code")]
    total_sessions = safe_int(connection.execute("SELECT count(*) FROM sessions").fetchone()[0])
    raw_observations = safe_int(connection.execute("SELECT count(*) FROM usage_observations").fetchone()[0])
    unique_observations = safe_int(connection.execute("SELECT count(DISTINCT event_id) FROM usage_observations").fetchone()[0])
    coverage = connection.execute("SELECT min(first_ts),max(last_ts) FROM sessions").fetchone()
    loop_raw = connection.execute("SELECT value FROM meta WHERE key='loop_headline'").fetchone()
    loop_headline = json.loads(loop_raw[0]) if loop_raw else {}
    public_ids = _public_project_ids(connection)
    days = []
    for row in connection.execute("SELECT * FROM daily_rollups ORDER BY day_utc,project_id,vendor,host_os"):
        classes = {key: safe_int(row[key]) for key in TOKEN_COLUMNS}
        days.append(
            {
                "date": row["day_utc"], "project_id": public_ids[str(row["project_id"])], "vendor": row["vendor"],
                "host_os": row["host_os"], "sessions": row["sessions"], "tokens": _total_tokens(str(row["vendor"]), classes),
                "cost_usd": rounded(row["cost_usd"]) or 0.0, "unpriced_tokens": row["unpriced_tokens"],
            }
        )
    activity_hours = []
    for row in connection.execute(
        """
        SELECT day_utc,vendor,host_os,CAST(strftime('%w',timestamp_utc) AS INTEGER) weekday_utc,
               CAST(strftime('%H',timestamp_utc) AS INTEGER) hour_utc,count(*) events
        FROM (""" + DEDUP_QUERY.replace("ORDER BY vendor, session_id, day_utc, timestamp_utc, event_id", "") + """)
        WHERE timestamp_utc IS NOT NULL
        GROUP BY day_utc,vendor,host_os,weekday_utc,hour_utc ORDER BY day_utc,vendor,host_os,weekday_utc,hour_utc
        """
    ):
        activity_hours.append({"date": row[0], "vendor": row[1], "host_os": row[2], "weekday_utc": row[3], "hour_utc": row[4], "events": row[5]})
    return {
        "schema_version": PUBLIC_SCHEMA_VERSION,
        "store_schema_version": STORE_SCHEMA_VERSION,
        "coverage": {"from": coverage[0], "to": coverage[1]},
        "totals": {
            "sessions": total_sessions,
            "tokens": sum(item["tokens"] for item in by_vendor.values()),
            "cost_usd": rounded(sum(item["cost_usd"] for item in by_vendor.values())) or 0.0,
            "unpriced_tokens": sum(item["unpriced_tokens"] for item in by_vendor.values()),
        },
        "by_vendor": by_vendor,
        "by_host_os": by_host,
        "by_model": dict(sorted(by_model.items())),
        "projects": projects,
        "buckets": {
            bucket: next((item for item in projects if item["project_code"] == bucket), {"project_id": bucket, "project_code": bucket, "sessions": 0, "tokens": 0, "cost_usd": 0.0})
            for bucket in sorted(BUCKET_IDS)
        },
        "unregistered_candidates": {"count": len(candidates), "codes": candidates},
        "source_roots": roots,
        "observations": {"raw": raw_observations, "unique": unique_observations, "deduplicated": max(0, raw_observations - unique_observations)},
        "daily": days,
        "activity_hours": activity_hours,
        "loop_headline": loop_headline,
        "store": {"integrity": store_integrity(connection), "semantic_digest": semantic_digest(connection)},
    }


STORE_DATASET_NAMES = ("projects", "sessions", "days", "rounds", "specs", "tests", "publications", "incidents", "outcomes", "code_changes")
DATASET_NAMES = STORE_DATASET_NAMES + ("attention_days", "metrics", "execution_timing")


def _public_project_ids(connection: sqlite3.Connection) -> dict[str, str]:
    return {
        str(row["project_id"]): str(row["public_label"] or row["project_code"])
        for row in connection.execute("SELECT project_id,project_code,public_label FROM projects")
    }


def _total_tokens(vendor: str, classes: dict[str, int]) -> int:
    return usage.token_total(vendor, vendor_classes(vendor, classes))


def machine_datasets(connection: sqlite3.Connection, *, as_of=None) -> tuple[dict[str, list[dict[str, Any]]], dict[str, list[dict[str, Any]]]]:
    """Return stable public and restricted-local record families from the store."""
    public_ids = _public_project_ids(connection)
    public: dict[str, list[dict[str, Any]]] = {name: [] for name in DATASET_NAMES}
    local: dict[str, list[dict[str, Any]]] = {name: [] for name in DATASET_NAMES}
    for row in connection.execute("SELECT * FROM projects ORDER BY project_id"):
        vendor_rows: dict[str, list[sqlite3.Row]] = {
            vendor: connection.execute("SELECT * FROM sessions WHERE project_id=? AND vendor=?", (row["project_id"], vendor)).fetchall()
            for vendor in sorted(VENDORS)
        }
        item = {
            "project_id": public_ids[str(row["project_id"])],
            "project_code": row["project_code"],
            "public_label": row["public_label"],
            "category": row["category"],
            "registered": bool(row["registered"]),
            "first_seen_at": row["first_seen_at"],
            "last_seen_at": row["last_seen_at"],
            "wsl_first_seen_at": row["first_seen_wsl_at"],
            "wsl_last_seen_at": row["last_seen_wsl_at"],
            "windows_first_seen_at": row["first_seen_windows_at"],
            "windows_last_seen_at": row["last_seen_windows_at"],
            "sessions": row["sessions"],
            "tokens": row["tokens"],
            "api_equivalent_cost_usd": rounded(row["cost_usd"]) or 0.0,
            "unpriced_tokens": row["unpriced_tokens"],
            "anthropic_sessions": len(vendor_rows["anthropic"]),
            "anthropic_tokens": sum(usage.token_total("anthropic", vendor_classes("anthropic", json.loads(item["tokens_json"]))) for item in vendor_rows["anthropic"]),
            "anthropic_cost_usd": rounded(sum(float(item["cost_usd"]) for item in vendor_rows["anthropic"])) or 0.0,
            "openai_sessions": len(vendor_rows["openai"]),
            "openai_tokens": sum(usage.token_total("openai", vendor_classes("openai", json.loads(item["tokens_json"]))) for item in vendor_rows["openai"]),
            "openai_cost_usd": rounded(sum(float(item["cost_usd"]) for item in vendor_rows["openai"])) or 0.0,
        }
        public["projects"].append(item)
        local["projects"].append({**item, "internal_project_id": row["project_id"], "real_name": row["real_name"], "canonical_path": row["canonical_path"]})
    for row in connection.execute("SELECT * FROM sessions ORDER BY public_session_id"):
        classes = json.loads(row["tokens_json"])
        models = json.loads(row["models_json"])
        item = {
            "session_id": row["public_session_id"],
            "vendor": row["vendor"],
            "model": models[0] if len(models) == 1 else "mixed" if models else "unknown",
            "host_os": row["host_os"],
            "project_id": public_ids[str(row["project_id"])],
            "started_at": row["first_ts"],
            "ended_at": row["last_ts"],
            **{key: safe_int(classes.get(key)) for key in TOKEN_COLUMNS},
            "tokens": _total_tokens(str(row["vendor"]), classes),
            "api_equivalent_cost_usd": rounded(row["cost_usd"]) or 0.0,
            "unpriced_tokens": row["unpriced_tokens"],
            "linkage": row["linkage"],
            "attribution": row["resolution"],
            "source_files": row["source_count"],
        }
        public["sessions"].append(item)
        local["sessions"].append(
            {
                **item,
                "raw_session_id": row["session_id"],
                "raw_cwd": row["raw_cwd"],
                "canonical_cwd": row["canonical_cwd"],
                "internal_project_id": row["project_id"],
                "candidate_code": row["candidate_code"],
            }
        )
    for row in connection.execute("SELECT * FROM daily_rollups ORDER BY day_utc,project_id,vendor,host_os"):
        classes = {key: safe_int(row[key]) for key in TOKEN_COLUMNS}
        item = {
            "date": row["day_utc"],
            "project_id": public_ids[str(row["project_id"])],
            "vendor": row["vendor"],
            "host_os": row["host_os"],
            "sessions": row["sessions"],
            **classes,
            "tokens": _total_tokens(str(row["vendor"]), classes),
            "api_equivalent_cost_usd": rounded(row["cost_usd"]) or 0.0,
            "unpriced_tokens": row["unpriced_tokens"],
        }
        public["days"].append(item)
        local["days"].append({**item, "internal_project_id": row["project_id"]})

    for row in connection.execute("SELECT record_id,record_json FROM loop_rounds ORDER BY record_id"):
        raw = json.loads(row["record_json"])
        builder = raw.get("builder") if isinstance(raw.get("builder"), dict) else {}
        judge = raw.get("judge") if isinstance(raw.get("judge"), dict) else {}
        item = {
            "round_id": row["record_id"],
            "spec_id": raw.get("spec"),
            "row_id": raw.get("row"),
            "round_number": safe_int(raw.get("round")),
            "verdict": raw.get("verdict"),
            "accepted": bool(raw.get("accepted")),
            "started_at": raw.get("started_at"),
            "ended_at": raw.get("ended_at"),
            "duration_minutes": raw.get("duration_minutes"),
            "findings": safe_int(raw.get("findings")),
            "builder_vendor": builder.get("vendor"),
            "builder_model": builder.get("model_observed"),
            "builder_tokens": safe_int(builder.get("tokens")),
            "builder_cost_usd": rounded(float(builder.get("usd") or 0)) or 0.0,
            "builder_attribution": builder.get("attribution"),
            "judge_vendor": judge.get("vendor"),
            "judge_model": judge.get("model_observed"),
            "judge_tokens": safe_int(judge.get("tokens")),
            "judge_cost_usd": rounded(float(judge.get("usd") or 0)) or 0.0,
            "judge_attribution": judge.get("attribution"),
            "tokens": safe_int(raw.get("total_tokens")),
            "api_equivalent_cost_usd": rounded(float(raw.get("total_usd") or 0)) or 0.0,
            "unpriced_tokens": safe_int(raw.get("unpriced_tokens")),
            "cost_status": raw.get("cost_status"),
        }
        public["rounds"].append(item)
        local["rounds"].append({**item, "evidence_record": raw})
    public["rounds"].sort(key=lambda item: (str(item.get("spec_id") or ""), safe_int(item.get("round_number")), str(item.get("round_id") or "")))
    local["rounds"].sort(key=lambda item: (str(item.get("spec_id") or ""), safe_int(item.get("round_number")), str(item.get("round_id") or "")))
    for row in connection.execute("SELECT record_id,record_json FROM loop_specs ORDER BY record_id"):
        raw = json.loads(row["record_json"])
        build = raw.get("build") if isinstance(raw.get("build"), dict) else {}
        judge = raw.get("judge") if isinstance(raw.get("judge"), dict) else {}
        item = {
            "spec_id": row["record_id"],
            "outcome": raw.get("outcome"),
            "accepted": bool(raw.get("accepted")),
            "rounds": safe_int(raw.get("rounds_count"), len(raw.get("rounds", [])) if isinstance(raw.get("rounds"), list) else 0),
            "wall_hours": raw.get("wall_hours"),
            "lead_hours": raw.get("lead_hours"),
            "lead_time_status": raw.get("lead_time_status"),
            "findings": safe_int(raw.get("findings_total")),
            "debt_at_accept": raw.get("debt_at_accept"),
            "build_tokens": safe_int(build.get("tokens")),
            "build_cost_usd": rounded(float(build.get("usd") or 0)) or 0.0,
            "judge_tokens": safe_int(judge.get("tokens")),
            "judge_cost_usd": rounded(float(judge.get("usd") or 0)) or 0.0,
        }
        public["specs"].append(item)
        local["specs"].append({**item, "evidence_record": raw})
    for row in connection.execute("SELECT record_id,record_json FROM test_runs ORDER BY record_id"):
        raw = json.loads(row["record_json"])
        item = {
            "test_run_id": row["record_id"],
            "observed_at": raw.get("timestamp"),
            "tests": safe_int(raw.get("tests")),
            "failures": safe_int(raw.get("failures")),
            "errors": safe_int(raw.get("errors")),
            "skipped": safe_int(raw.get("skipped")),
            "duration_seconds": rounded(float(raw.get("seconds") or 0)) or 0.0,
        }
        public["tests"].append(item)
        local["tests"].append({**item, "evidence_record": raw})
    for dataset, table, id_key in (("publications", "publications", "publication_id"), ("incidents", "incidents", "incident_id")):
        for row in connection.execute(f"SELECT record_id,record_json FROM {table} ORDER BY record_id"):
            raw = json.loads(row["record_json"])
            item = {id_key: row["record_id"], "observed_at": None, "metrics": raw}
            public[dataset].append(item)
            local[dataset].append(item)
    import outcomes as receipt_outcomes

    public["outcomes"], local["outcomes"] = receipt_outcomes.public_rows(connection, as_of=as_of)
    import code_evidence

    public["code_changes"] = code_evidence.public_rows(connection)
    local["code_changes"] = [dict(row) for row in public["code_changes"]]
    return public, local


def validate_json_type(value: Any, expected: str) -> bool:
    return {
        "object": isinstance(value, dict),
        "array": isinstance(value, list),
        "string": isinstance(value, str),
        "integer": isinstance(value, int) and not isinstance(value, bool),
        "number": isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value)),
        "boolean": isinstance(value, bool),
        "null": value is None,
    }.get(expected, False)


def validate_record(record: dict[str, Any], schema: dict[str, Any]) -> list[str]:
    """Small deterministic validator for the repository's flat-record schemas."""
    errors: list[str] = []
    properties = schema.get("properties") if isinstance(schema.get("properties"), dict) else {}
    for name in schema.get("required", []):
        if name not in record:
            errors.append(f"required:{name}")
    if schema.get("additionalProperties") is False:
        for name in record:
            if name not in properties:
                errors.append(f"additional:{name}")
    for name, value in record.items():
        rule = properties.get(name)
        if not isinstance(rule, dict):
            continue
        raw_types = rule.get("type")
        types = raw_types if isinstance(raw_types, list) else [raw_types]
        if not any(validate_json_type(value, expected) for expected in types if isinstance(expected, str)):
            errors.append(f"type:{name}")
            continue
        if isinstance(rule.get("enum"), list) and value not in rule["enum"]:
            errors.append(f"enum:{name}")
        if "const" in rule and value != rule["const"]:
            errors.append(f"const:{name}")
        minimum = rule.get("minimum")
        if isinstance(minimum, (int, float)) and isinstance(value, (int, float)) and not isinstance(value, bool) and value < minimum:
            errors.append(f"minimum:{name}")
        if isinstance(value, str) and rule.get("pattern") and not re.fullmatch(str(rule["pattern"]), value):
            errors.append(f"pattern:{name}")
        if isinstance(value, str) and isinstance(rule.get("minLength"), int) and len(value) < rule["minLength"]:
            errors.append(f"minLength:{name}")
        if isinstance(value, dict) and rule.get("type") == "object":
            errors.extend(f"nested:{name}:{error}" for error in validate_record(value, rule))
    return sorted(errors)


def validate_attention_row(record: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    modes = record.get("mode_seconds") if isinstance(record.get("mode_seconds"), dict) else {}
    if safe_int(record.get("attention_seconds"), -1) != sum(safe_int(modes.get(mode), -1) for mode in ("plan", "guide", "review", "rework", "direct")):
        errors.append("attention_mode_sum")
    forbidden = {"event_id", "started_at", "ended_at", "path", "note", "label", "account", "host"}
    if forbidden.intersection(record):
        errors.append("attention_private_field")
    return errors


def add_registry_only_projects(
    project_root: Path,
    public: dict[str, list[dict[str, Any]]],
    local: dict[str, list[dict[str, Any]]],
) -> None:
    """Keep every approved projects.json id joinable before provider usage appears."""
    registry = read_json(project_root / "projects.json")
    rows = registry.get("projects") if isinstance(registry.get("projects"), list) else []
    observed = {str(row.get("project_id")) for row in public["projects"]}
    for raw in rows:
        if not isinstance(raw, dict):
            continue
        project_code = str(raw.get("project_id") or "")
        public_label = raw.get("public_label") if isinstance(raw.get("public_label"), str) else None
        project_id = str(public_label or project_code)
        if (
            project_id in observed
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", project_code)
            or not project_id
        ):
            continue
        item = {
            "project_id": project_id,
            "project_code": project_code,
            "public_label": public_label,
            "category": str(raw.get("category") or "registered"),
            "registered": True,
            "first_seen_at": None,
            "last_seen_at": None,
            "wsl_first_seen_at": None,
            "wsl_last_seen_at": None,
            "windows_first_seen_at": None,
            "windows_last_seen_at": None,
            "sessions": 0,
            "tokens": 0,
            "api_equivalent_cost_usd": 0.0,
            "unpriced_tokens": 0,
            "anthropic_sessions": 0,
            "anthropic_tokens": 0,
            "anthropic_cost_usd": 0.0,
            "openai_sessions": 0,
            "openai_tokens": 0,
            "openai_cost_usd": 0.0,
        }
        public["projects"].append(item)
        local["projects"].append({**item, "internal_project_id": project_code, "real_name": None, "canonical_path": None})
        observed.add(project_id)
    public["projects"].sort(key=lambda row: str(row.get("project_id") or ""))
    local["projects"].sort(key=lambda row: str(row.get("project_id") or ""))


def dataset_coverage(rows: list[dict[str, Any]]) -> dict[str, str | None]:
    candidates = [
        value
        for row in rows
        for key, value in row.items()
        if (key == "date" or key.endswith("_at")) and isinstance(value, str)
    ]
    return {"from": min(candidates) if candidates else None, "to": max(candidates) if candidates else None}


def _write_jsonl(
    path: Path,
    rows: list[dict[str, Any]],
    preserved_lines: dict[tuple[str, str], tuple[dict[str, Any], str]] | None = None,
) -> str:
    rendered: list[str] = []
    for row in rows:
        preserved = None
        if preserved_lines is not None:
            preserved = preserved_lines.get(attention_ledger.attention_row_key(row))
        if preserved is not None and preserved[0] == row:
            rendered.append(preserved[1])
        else:
            rendered.append(
                json.dumps(row, sort_keys=True, separators=(",", ":"), ensure_ascii=True) + "\n"
            )
    payload = "".join(rendered)
    atomic_text(path, payload)
    return hashlib.sha256(payload.encode()).hexdigest()


def write_machine_layers(
    project_root: Path,
    state_root: Path,
    snapshot: dict[str, Any],
    metric_catalog: list[dict[str, Any]] | None = None,
) -> list[Path]:
    import execution_timing

    attention = snapshot.get("metrics", {}).get("attention", {})
    if isinstance(attention, dict) and attention.get("public_history_status") == "invalid":
        raise ObservatoryError("attention_history_invalid")
    try:
        existing_attention_records = attention_ledger.read_public_attention_records(
            project_root / "data" / "machine" / "attention_days.jsonl"
        )
    except attention_ledger.AttentionError as exc:
        raise ObservatoryError("attention_history_invalid") from exc
    preserved_attention_lines = {
        attention_ledger.attention_row_key(row): (row, raw_line)
        for row, raw_line in existing_attention_records
    }
    snapshot_date = str(
        snapshot.get("collection", {}).get("date")
        or str(snapshot.get("generated_at") or "")[:10]
    )
    if any(str(row.get("date")) >= snapshot_date for row, _raw_line in existing_attention_records):
        raise ObservatoryError("attention_history_invalid")
    store_path = state_root / STORE_NAME
    generated_at = str(snapshot.get("generated_at") or iso(utc_now()))
    as_of = execution_timing.instant(generated_at)
    if as_of is None:
        raise ObservatoryError("execution_timing_watermark_invalid")
    connection = connect_store(store_path)
    try:
        connection.execute("BEGIN")
        with read_scope(connection):
            public, local = machine_datasets(connection, as_of=as_of)
            timing_rows = execution_timing.read_observations(connection, as_of)
        public["execution_timing"] = execution_timing.public_rows(timing_rows)
        local["execution_timing"] = public["execution_timing"]
        store_summary = public_summary(connection)
        import code_evidence

        code_coverage = code_evidence.coverage(connection)
    finally:
        connection.close()
    add_registry_only_projects(project_root, public, local)
    attention = snapshot.get("metrics", {}).get("attention", {})
    if (
        isinstance(attention, dict)
        and attention.get("publication_enabled") is True
        and isinstance(attention.get("days"), list)
    ):
        attention_rows = attention["days"]
    else:
        # Disabling future publication cannot erase already-published closed
        # history. A never-enabled installation still emits a valid zero-row
        # dataset because this file does not yet exist.
        attention_rows = [row for row, _raw_line in existing_attention_records]
    public["attention_days"] = sorted(
        [dict(row) for row in attention_rows if isinstance(row, dict)],
        key=lambda row: (str(row.get("date") or ""), str(row.get("project_id") or "")),
    )
    local["attention_days"] = [dict(row) for row in public["attention_days"]]
    public["metrics"] = [dict(row) for row in (metric_catalog or [])]
    local["metrics"] = [dict(row) for row in (metric_catalog or [])]
    schemas: dict[str, dict[str, Any]] = {}
    for name in DATASET_NAMES:
        schema = read_json(project_root / "data" / "schema" / f"{name}.schema.json")
        if not schema:
            raise ObservatoryError(f"schema_missing_{name}")
        schemas[name] = schema
        violations = [error for row in public[name] for error in validate_record(row, schema)]
        if name == "attention_days":
            violations.extend(error for row in public[name] for error in validate_attention_row(row))
        if violations:
            raise ObservatoryError(f"schema_validation_{name}_{violations[0]}")
    project_codes = {str(row.get("project_code")) for row in public["projects"]}
    if any(str(row.get("project_id")) not in project_codes for row in public["attention_days"]):
        raise ObservatoryError("attention_project_join_failed")
    if any(str(row.get("project_id")) not in project_codes for row in public["code_changes"]):
        raise ObservatoryError("code_project_join_failed")
    if any(facts.get("project_id") is not None and facts['project_id'] not in project_codes
           for row in public['outcomes'] for facts in (row, row.get('performance', {}))):
        raise ObservatoryError('outcome_project_join_failed')
    economics_facts = snapshot.get('metrics', {}).get('economics')
    if economics_facts is not None and public['outcomes'] != economics_facts.get('outcomes', []):
        raise ObservatoryError("store_envelope_machine_reconciliation_failed")
    timing_windows = execution_timing.browser_windows(public["execution_timing"], as_of.date().isoformat())
    if (not all(execution_timing.valid_public_row(row) for row in public["execution_timing"])
            or timing_windows != execution_timing.browser_windows(timing_rows, as_of.date().isoformat())):
        raise ObservatoryError("execution_timing_reconciliation_failed")
    snapshot.setdefault("metrics", {})["execution_timing"] = {
        "as_of": execution_timing.iso(as_of), "windows": timing_windows,
    }
    machine_root = project_root / "data" / "machine"
    local_root = state_root / "machine"
    machine_root.mkdir(parents=True, exist_ok=True)
    private_directory(local_root)
    written: list[Path] = []
    entries: list[dict[str, Any]] = []
    local_entries: list[dict[str, Any]] = []
    semantics = {
        "projects": "One public project identity or bulk bucket with lifetime totals and per-OS coverage.",
        "sessions": "One provider session after cross-source event deduplication; working directories are excluded.",
        "days": "UTC daily usage by public project identity, vendor, and host operating system.",
        "rounds": "Outcome-rich governed-loop round facts with usage attribution.",
        "specs": "Outcome-rich governed-loop feature-cycle facts.",
        "tests": "Sanitized governed-loop test-run facts.",
        "publications": "Sanitized publication/deploy aggregate observations.",
        "incidents": "Sanitized quality/incident aggregate observations.",
        "attention_days": "Explicitly opted-in UTC operator-timer aggregates by stable projects.project_code; completeness depends on operator timer use, and absent rows are not observed zero attention.",
        "metrics": "Definitions, exact derivations, sources, caveats, units, and page-versus-machine surface decisions.",
        "outcomes": "Successor outcome receipts: original counts, dispositions, review and check fields, and optional performance classified by exact task timing or single-attempt OA delivery evidence. No native task identities or receipt content.",
        "code_changes": "Deduplicated explicitly configured read-only Git first-parent revisions and numeric shortstat, joined by projects.project_code. No filenames, code, author, message or native revision; never a quality or productivity score.",
        "execution_timing": "One deidentified sample per stable measurement subject and metric. Date is the UTC cohort date. Interval microseconds are relative to the first boundary; union them to reproduce duration. Identical rows can represent distinct subjects. Incomplete and invalid samples have no duration.",
    }
    for name in DATASET_NAMES:
        path = machine_root / f"{name}.jsonl"
        digest = _write_jsonl(
            path,
            public[name],
            preserved_attention_lines if name == "attention_days" else None,
        )
        written.append(path)
        entries.append(
            {
                "dataset": name,
                "path": f"data/machine/{name}.jsonl",
                "schema": f"data/schema/{name}.schema.json",
                "rows": len(public[name]),
                "sha256": digest,
                "coverage": dataset_coverage(public[name]),
                "semantics": semantics[name],
                **({'source_coverage': code_coverage} if name == 'code_changes' else {}),
                **({"performance_coverage": dataset_coverage([row["performance"] for row in public[name]
                                                              if "performance" in row])} if name == "outcomes" else {}),
                **({"report": snapshot["metrics"]["execution_timing"]} if name == "execution_timing" else {}),
            }
        )
        local_path = local_root / f"{name}.jsonl"
        local_digest = _write_jsonl(local_path, local[name])
        local_entries.append({"dataset": name, "path": local_path.name, "rows": len(local[name]), "sha256": local_digest, "restricted": True})
    manifest = {"schema_version": PUBLIC_SCHEMA_VERSION, "generated_at": generated_at, "datasets": entries}
    manifest_path = machine_root / "MANIFEST.json"
    atomic_text(manifest_path, json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    written.append(manifest_path)
    atomic_text(local_root / "MANIFEST.json", json.dumps({"schema_version": PUBLIC_SCHEMA_VERSION, "generated_at": generated_at, "store": STORE_NAME, "datasets": local_entries}, indent=2, sort_keys=True) + "\n", 0o600)

    machine_totals = {
        "sessions": len(public["sessions"]),
        "tokens": sum(safe_int(row["tokens"]) for row in public["sessions"]),
        "cost_usd": rounded(sum(float(row["api_equivalent_cost_usd"]) for row in public["sessions"])) or 0.0,
        "unpriced_tokens": sum(safe_int(row["unpriced_tokens"]) for row in public["sessions"]),
        "attention_seconds": sum(safe_int(row["attention_seconds"]) for row in public["attention_days"]),
    }
    envelope = snapshot.get("metrics", {}).get("observatory", {}).get("totals", {})
    comparisons = {
        "sessions": safe_int(envelope.get("sessions")) == machine_totals["sessions"] == safe_int(store_summary["totals"]["sessions"]),
        "tokens": safe_int(envelope.get("tokens")) == machine_totals["tokens"] == safe_int(store_summary["totals"]["tokens"]),
        "unpriced_tokens": safe_int(envelope.get("unpriced_tokens")) == machine_totals["unpriced_tokens"] == safe_int(store_summary["totals"]["unpriced_tokens"]),
        "cost_usd": abs(float(envelope.get("cost_usd") or 0) - machine_totals["cost_usd"]) < 0.01 and abs(float(store_summary["totals"]["cost_usd"]) - machine_totals["cost_usd"]) < 0.01,
        "attention_seconds": machine_totals["attention_seconds"] == sum(safe_int(row.get("attention_seconds")) for row in attention_rows),
        "execution_timing": True,
    }
    if economics_facts is not None:
        comparisons['outcome_economics'] = True
        comparisons['code_changes'] = public['code_changes'] == economics_facts.get('code_changes', [])
    reconciliation = {"status": "ok" if all(comparisons.values()) else "fail", "store_envelope_machine": comparisons, "machine_totals": machine_totals}
    snapshot.setdefault("metrics", {}).setdefault("observatory", {})["reconciliation"] = reconciliation
    if reconciliation["status"] != "ok":
        raise ObservatoryError("store_envelope_machine_reconciliation_failed")

    today = str(snapshot.get("collection", {}).get("date") or generated_at[:10])
    global_day = {
        "schema_version": PUBLIC_SCHEMA_VERSION,
        "date": today,
        "collected_at": generated_at,
        "rollups": [row for row in public["days"] if row["date"] == today],
    }
    history_path = project_root / "data" / "history" / f"global-{today}.json"
    atomic_text(history_path, json.dumps(global_day, indent=2, sort_keys=True) + "\n")
    written.append(history_path)
    return written


def _collect_into(
    store_path: Path,
    config: dict[str, Any],
    project_root: Path,
    now: dt.datetime,
    loop_snapshot: dict[str, Any],
    *,
    rebuild: bool,
    allow_legacy_import: bool,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    state_root = configured_state_root(config)
    salt = load_or_create_salt(state_root)
    registry = normalize_registry(config, project_root, salt)
    prices = usage.load_prices(project_root / "prices.json")
    connection = connect_store(store_path)
    if rebuild:
        import code_evidence
        import execution_timing

        code_evidence.preserve_rebuild_history(state_root / STORE_NAME, connection)
        preserve_filing_history(state_root / STORE_NAME, connection)
        preserve_pruned_sources(state_root / STORE_NAME, connection, configured_roots(config))
        execution_timing.ensure_schema(connection)
        execution_timing.preserve_rebuild_history(state_root / STORE_NAME, connection)
    started_at = iso(now) or ""
    run_id = connection.execute("INSERT INTO runs(started_at,mode,status) VALUES(?,?,?)", (started_at, "rebuild" if rebuild else "incremental", "running")).lastrowid
    connection.commit()
    root_results: list[dict[str, Any]] = []
    try:
        for root in configured_roots(config):
            root_results.append(scan_one_root(connection, root, state_root, now, rebuild=rebuild, allow_legacy_import=allow_legacy_import))
        import signals

        try:
            # Restricted turn/session metadata with its own bounded budget; a
            # failure is named and never aborts usage collection.
            signals.collect(connection, config, now, budget_seconds=None if not rebuild else 0.0)
        except Exception as exc:  # pragma: no cover - isolation path
            with contextlib.suppress(sqlite3.Error), connection:
                connection.execute(
                    "INSERT OR REPLACE INTO meta(key,value) VALUES('signals_last_run',?)",
                    (json.dumps({"status": "error", "detail_code": type(exc).__name__, "observed_at": iso(now)}),),
                )
        import outcomes as receipt_outcomes

        for receipt in receipt_outcomes.ingest_receipt_roots(connection, config, now):
            root_results.append({"root_id": receipt["root_id"], "status": receipt["status"], "files": receipt["files"], "changed": receipt["ingested"], "reused": 0, "strategy": "receipts", "seconds": 0.0})
        rows, resolutions = regenerate_derived(connection, registry, salt, prices, now)
        import portfolio

        # Private tier only: identities, imports and per-source period rows never touch public tables.
        portfolio.record_local_identities(connection, config)
        portfolio.ingest_imports(connection, config, state_root, now)
        portfolio.regenerate(connection, rows, resolutions, prices)
        import forecasting

        forecasting.retain_capacity(connection, state_root, now)
        import economics
        import code_evidence

        economics.retain_configuration(connection, registry, config)
        code_evidence.collect(connection, config, registry, salt, now)
        economics.ensure_evidence_projects(connection, registry, loop_snapshot)
        del rows
        ingest_loop_snapshot(connection, loop_snapshot)
        digest = semantic_digest(connection)
        with connection:
            # The run becomes 'success' only through finish_run, after the machine layers, schema
            # validation and page outputs have been written; consumers read only successful runs.
            connection.execute("UPDATE runs SET finished_at=?,status='collected',detail_code='outputs_pending',semantic_digest=? WHERE run_id=?", (iso(utc_now()), digest, run_id))
        summary = public_summary(connection)
        summary["run_id"] = int(run_id)
    except Exception:
        with contextlib.suppress(sqlite3.Error):
            connection.execute("UPDATE runs SET finished_at=?,status='failure',detail_code='collection_failed' WHERE run_id=?", (iso(utc_now()), run_id))
            connection.commit()
        raise
    finally:
        connection.close()
    return summary, root_results


def finish_run(state_root: Path, run_id: int | None, status: str, detail_code: str) -> bool:
    """Finalize a collected run once its outputs are written (success) or failed.

    ``run_id`` None targets the newest run still awaiting outputs. Returns whether a run changed.
    """

    if status not in {"success", "failure"}:
        raise ObservatoryError("run_status_invalid")
    store = state_root / STORE_NAME
    if not store.is_file():
        return False
    connection = connect_store(store)
    try:
        with connection:
            if run_id is None:
                row = connection.execute("SELECT run_id FROM runs WHERE status='collected' ORDER BY run_id DESC LIMIT 1").fetchone()
                if row is None:
                    return False
                run_id = int(row[0])
            cursor = connection.execute(
                "UPDATE runs SET finished_at=?,status=?,detail_code=? WHERE run_id=? AND status='collected'",
                (iso(utc_now()), status, detail_code, int(run_id)),
            )
            return cursor.rowcount == 1
    finally:
        connection.close()


def collect_observatory(
    config: dict[str, Any],
    project_root: Path,
    loop_snapshot: dict[str, Any],
    now: dt.datetime | None = None,
    *,
    rebuild: bool = False,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    now = now or utc_now()
    obs = config.get("observatory") if isinstance(config.get("observatory"), dict) else {}
    if not obs.get("enabled"):
        return {
            "schema_version": PUBLIC_SCHEMA_VERSION,
            "status": "disabled",
            "totals": {"sessions": 0, "tokens": 0, "cost_usd": 0.0, "unpriced_tokens": 0},
            "source_roots": [],
        }, []
    state_root = configured_state_root(config)
    canonical = state_root / STORE_NAME
    if not rebuild:
        return _collect_into(canonical, config, project_root, now, loop_snapshot, rebuild=False, allow_legacy_import=True)
    temporary = state_root / f".{STORE_NAME}.rebuild"
    for suffix in ("", "-wal", "-shm"):
        with contextlib.suppress(FileNotFoundError):
            Path(str(temporary) + suffix).unlink()
    try:
        summary, roots = _collect_into(temporary, config, project_root, now, loop_snapshot, rebuild=True, allow_legacy_import=False)
        check = connect_store(temporary)
        try:
            import forecasting

            forecasting.preserve_rebuild_history(canonical, check)
            if store_integrity(check) != "ok":
                raise ObservatoryError("rebuilt_store_integrity_failed")
        finally:
            check.close()
        os.replace(temporary, canonical)
        for suffix in ("-wal", "-shm"):
            with contextlib.suppress(FileNotFoundError):
                Path(str(temporary) + suffix).unlink()
        return summary, roots
    except Exception:
        for suffix in ("", "-wal", "-shm"):
            with contextlib.suppress(FileNotFoundError):
                Path(str(temporary) + suffix).unlink()
        raise


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Metadata-only machine-wide LLM observatory")
    parser.add_argument("--config", type=Path, default=Path(__file__).resolve().parent / "sources.local.json")
    parser.add_argument("--project-root", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("--rebuild", action="store_true")
    parser.add_argument("--digest", action="store_true")
    parser.add_argument("--registry-code", metavar="PATH")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    config = read_json(args.config)
    state_root = configured_state_root(config)
    if args.registry_code:
        canonical = canonicalize_path(args.registry_code)
        if not canonical:
            print("[registry] invalid_path")
            return 2
        salt = load_or_create_salt(state_root)
        print(f"[registry] project_id={project_code(canonical, salt)} fingerprint={path_fingerprint(canonical, salt)}")
        return 0
    store = state_root / STORE_NAME
    if args.digest:
        connection = connect_store(store)
        try:
            print(semantic_digest(connection))
        finally:
            connection.close()
        return 0
    snapshot = read_json(args.project_root / "data" / "telemetry.json")
    summary, roots = collect_observatory(config, args.project_root, snapshot, rebuild=args.rebuild)
    finish_run(state_root, summary.get("run_id"), "success", "store_only")
    for root in roots:
        print(f"[{root['root_id']}] {root['status']}: files={root['files']} changed={root['changed']} reused={root['reused']} strategy={root['strategy']} seconds={root['seconds']}")
    print(f"[observatory] sessions={summary.get('totals',{}).get('sessions',0)} integrity={summary.get('store',{}).get('integrity','n/a')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
