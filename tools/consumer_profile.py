#!/usr/bin/env python3
"""Read-only profile of one consumer read on a private copy of the store (TQ-R01).

The live store is never written: it is copied with SQLite's online backup from a
read-only connection into ``<state root>/consumer-profile/<run>/`` beside a fixed
state root (the store copy plus the small state files the view reads) and a fixed
data root (``data/telemetry.js``, ``prices.json``, ``projects.json`` and, when
present, the untracked subscriptions file). Each code version runs in its own
child process from an export of its commit, reads only those folders, and sees
one fixed clock. Between the start commit's runs and a candidate's runs the copy,
and only the copy, is brought to the candidate's store version through the
collector's own migration and rollup build. No source is scanned.

    python3 tools/consumer_profile.py run --base COMMIT [--candidate COMMIT] [--scope-file FILE]
    python3 tools/consumer_profile.py watch --pid OA_SERVER_PID

The receipt holds counts, block names, statement text without values and the
commits' hashes: no path, session id, project name or account. The captured full
scope and every consumer output stay in the private state root, and the run's
copies are removed when it ends unless ``--keep`` is given.
"""

from __future__ import annotations

import argparse
import datetime as dt
import functools
import io
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
import time
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any

RECEIPT_CONTRACT = "telemetry-consumer-profile-v1"
STORE_NAME = "observatory.sqlite3"
PROFILE_DIR = "consumer-profile"
SCOPE_FILE = "full-scope.json"
MINIMAL_SCOPE = {"days": 30, "history": {"days": 30}, "weekly_account": True}
STATE_FILES = ("publish-status.json", "pages-status.json", "claude-usage.json", "projects.local.json", "economics-ledger.jsonl",
               "attention-active.json", "attention-intervals.jsonl", "clock-watermark.json")
DATA_FILES = ("data/telemetry.js", "prices.json", "projects.json", "subscriptions.local.json")
CODE_PATHS = (":(glob)*.py", "tools", "data/schema")
IO_FIELDS = ("rchar", "syscr", "wchar", "syscw", "read_bytes", "write_bytes", "cancelled_write_bytes")
METRICS = IO_FIELDS + ("cpu_seconds", "wall_seconds")
# Blocks of the view, wrapped when the module under test defines them. A missing name is skipped.
BLOCKS = {
    "consumer": ("generation", "projects_view", "sessions_view", "capacity_view", "coverage_view", "attention_view", "_attention_intervals",
                 "publication_view", "collection_view", "oa_attribution_view", "freshness_view", "pricing_view", "top_sessions_view"),
    "portfolio": ("period_view", "sources_view", "conflicts_view", "history_view"),
    "forecasting": ("view", "capacity_references", "_samples", "_allowance"),
    "outcome_quality": ("quality_view", "accounting_view", "feature_history_view", "experiment_view", "_managed_sessions"),
    "economics": ("consumer_view",),
    "observatory": ("read_registry",),
    "signals": ("baseline_view",),
}
WATCH_LIMIT_SECONDS = 20 * 60


class ProfileError(RuntimeError):
    """A named refusal; nothing was changed."""


def default_state_root() -> Path:
    return Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local" / "state") / "agent-telemetry"


def _iso(value: dt.datetime) -> str:
    return value.astimezone(dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _private_dir(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path, 0o700)
    return path


_LITERAL = re.compile(r"[xX]?'(?:[^']|'')*'|\b\d+(?:\.\d+)?(?:[eE][-+]?\d+)?\b")


def normalize_sql(sql: str) -> str:
    """Statement text without values: every literal becomes ``?`` and whitespace collapses."""
    return " ".join(_LITERAL.sub("?", sql).split())


# --- the child: one code version, one measurement -------------------------------------------


class Meter:
    """Process I/O accounting from /proc/self/io, net of the meter's own reads."""

    def __init__(self) -> None:
        self.fd = os.open("/proc/self/io", os.O_RDONLY)
        self.probes = 0
        self.probe_bytes = 0

    def sample(self) -> dict[str, float]:
        raw = os.pread(self.fd, 512, 0)
        values: dict[str, float] = {}
        for line in raw.decode("ascii").splitlines():
            key, _, number = line.partition(":")
            if key in IO_FIELDS:
                values[key] = int(number)
        values["rchar"] -= self.probe_bytes
        values["syscr"] -= self.probes
        self.probes += 1
        self.probe_bytes += len(raw)
        values["cpu_seconds"] = time.process_time()
        values["wall_seconds"] = time.perf_counter()
        return values


def _delta(after: dict[str, float], before: dict[str, float]) -> dict[str, float]:
    return {key: after[key] - before[key] for key in METRICS}


def _add(target: dict[str, float], values: dict[str, float]) -> None:
    for key in METRICS:
        target[key] = target.get(key, 0) + values[key]


def _rounded(values: dict[str, float]) -> dict[str, float | int]:
    return {key: round(values.get(key, 0), 6) if key.endswith("seconds") else int(values.get(key, 0)) for key in METRICS}


class Tracker:
    """Charges every interval to the innermost block and the statement it last started."""

    def __init__(self, meter: Meter) -> None:
        self.meter = meter
        self.stack = ["(view)"]
        self.statement: str | None = None
        self.last = meter.sample()
        self.blocks: dict[str, dict[str, Any]] = {}

    def _block(self, label: str) -> dict[str, Any]:
        return self.blocks.setdefault(label, {"calls": 0, "depth": None, "inclusive": {}, "exclusive": {}, "statements": {}})

    def charge(self) -> dict[str, float]:
        now = self.meter.sample()
        spent = _delta(now, self.last)
        block = self._block(self.stack[-1])
        _add(block["exclusive"], spent)
        if self.statement is not None:
            _add(block["statements"].setdefault(self.statement, {"executions": 0, "metrics": {}})["metrics"], spent)
        self.last = now
        return now

    def enter(self, label: str) -> dict[str, float]:
        start = self.charge()
        block = self._block(label)
        block["calls"] += 1
        block["depth"] = len(self.stack) - 1 if block["depth"] is None else min(block["depth"], len(self.stack) - 1)
        self.stack.append(label)
        self.statement = None
        return start

    def leave(self, label: str, start: dict[str, float]) -> None:
        end = self.charge()
        _add(self._block(label)["inclusive"], _delta(end, start))
        self.stack.pop()
        self.statement = None

    def trace(self, sql: str) -> None:
        self.charge()
        self.statement = normalize_sql(sql)
        self._block(self.stack[-1])["statements"].setdefault(self.statement, {"executions": 0, "metrics": {}})["executions"] += 1


def _install(tracker: Tracker) -> None:
    original_connect = sqlite3.connect

    @functools.wraps(original_connect)
    def connect(*args: Any, **kwargs: Any) -> sqlite3.Connection:
        connection = original_connect(*args, **kwargs)
        connection.set_trace_callback(tracker.trace)
        return connection

    sqlite3.connect = connect  # type: ignore[assignment]
    for module_name, names in BLOCKS.items():
        module = sys.modules.get(module_name) or __import__(module_name)
        for name in names:
            original = getattr(module, name, None)
            if not callable(original):
                continue
            label = f"{module_name}.{name}"

            def wrapper(*args: Any, __original: Any = original, __label: str = label, **kwargs: Any) -> Any:
                start = tracker.enter(__label)
                try:
                    return __original(*args, **kwargs)
                finally:
                    tracker.leave(__label, start)

            setattr(module, name, functools.wraps(original)(wrapper))


def _plans(store: Path, statements: set[str]) -> dict[str, list[str] | None]:
    connection = sqlite3.connect(f"file:{store}?mode=ro", uri=True)
    plans: dict[str, list[str] | None] = {}
    try:
        for sql in sorted(statements):
            if not re.match(r"(?i)\s*(select|with)\b", sql):
                plans[sql] = None
                continue
            try:
                rows = connection.execute(f"EXPLAIN QUERY PLAN {sql}", [None] * sql.count("?")).fetchall()
                plans[sql] = [str(row[3]) for row in rows]
            except sqlite3.Error:
                plans[sql] = None
    finally:
        connection.close()
    return plans


def _child_view(spec: dict[str, Any]) -> dict[str, Any]:
    import consumer

    meter = Meter()
    clock = dt.datetime.fromisoformat(spec["clock"].replace("Z", "+00:00"))
    tracker = Tracker(meter) if spec["instrument"] else None
    if tracker is not None:
        _install(tracker)
    start = meter.sample()
    view = consumer.consumer_view(Path(spec["project_root"]), Path(spec["state_root"]), spec["scope"], now=clock)
    end = meter.sample()
    text = json.dumps(view, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    Path(spec["output"]).write_text(text, encoding="ascii")
    result: dict[str, Any] = {"total": _rounded(_delta(end, start)), "output_bytes": len(text)}
    if tracker is not None:
        tracker.charge()
        statements = {sql for block in tracker.blocks.values() for sql in block["statements"]}
        plans = _plans(Path(spec["state_root"]) / STORE_NAME, statements)
        result["blocks"] = [
            {"block": label, "calls": block["calls"], "depth": block["depth"] or 0,
             "inclusive": _rounded(block["inclusive"]) if block["calls"] else None, "exclusive": _rounded(block["exclusive"]),
             "statements": sorted(({"sql": sql, "executions": item["executions"], **_rounded(item["metrics"]), "plan": plans.get(sql)}
                                   for sql, item in block["statements"].items()), key=lambda item: (-item["rchar"], item["sql"]))}
            for label, block in sorted(tracker.blocks.items())]
        result["instrumentation"] = {"probes": meter.probes, "probe_bytes": meter.probe_bytes}
    return result


def _child_probe(spec: dict[str, Any]) -> dict[str, Any]:
    import consumer

    meter = Meter()
    statements: list[str] = []
    original_connect = sqlite3.connect

    def connect(*args: Any, **kwargs: Any) -> sqlite3.Connection:
        connection = original_connect(*args, **kwargs)
        connection.set_trace_callback(lambda sql: statements.append(normalize_sql(sql)))
        return connection

    sqlite3.connect = connect  # type: ignore[assignment]
    stdout, stderr = io.StringIO(), io.StringIO()
    start = meter.sample()
    try:
        with redirect_stdout(stdout), redirect_stderr(stderr):
            status = consumer.main(["--json", "--generation", "--project-root", spec["project_root"], "--state-root", spec["state_root"]])
    except SystemExit as exit_:
        status = exit_.code if isinstance(exit_.code, int) else 1
    end = meter.sample()
    Path(spec["output"]).write_text(stdout.getvalue(), encoding="utf-8")
    return {"exit_status": status, "stdout_bytes": len(stdout.getvalue()), "statements": len(statements),
            "statement_text": sorted(set(statements)), "total": _rounded(_delta(end, start))}


def _child_migrate(spec: dict[str, Any]) -> dict[str, Any]:
    import observatory

    connection = sqlite3.connect(spec["store"])
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("PRAGMA foreign_keys=ON")
        before = int(connection.execute("PRAGMA user_version").fetchone()[0])
        started = time.perf_counter()
        observatory.migrate(connection)
        refresh = getattr(observatory, "refresh_managed_rollup", None)
        if callable(refresh):
            with connection:
                refresh(connection)
        after = int(connection.execute("PRAGMA user_version").fetchone()[0])
    finally:
        connection.close()
    return {"from_version": before, "to_version": after, "rollup_built": callable(refresh), "seconds": round(time.perf_counter() - started, 6)}


def _child(argv: list[str]) -> int:
    spec = json.loads(argv[0])
    # Only the exported code version is importable: never this tool's own folder or checkout.
    sys.path[:] = [spec["code_root"]] + [entry for entry in sys.path[1:] if entry and Path(entry).resolve() != Path(__file__).resolve().parent]
    sys.dont_write_bytecode = True
    result = {"view": _child_view, "probe": _child_probe, "migrate": _child_migrate}[spec["mode"]](spec)
    Path(spec["result"]).write_text(json.dumps(result, sort_keys=True), encoding="utf-8")
    return 0


# --- the parent: copy, run, compare, receipt ------------------------------------------------


def _run_child(spec: dict[str, Any], work: Path) -> dict[str, Any]:
    result_path = work / f"result-{os.getpid()}-{time.monotonic_ns()}.json"
    spec = {**spec, "result": str(result_path)}
    env = {key: value for key, value in os.environ.items() if not key.startswith("PYTHON")}
    env.update({"PYTHONHASHSEED": "0", "PYTHONDONTWRITEBYTECODE": "1"})
    completed = subprocess.run([sys.executable, str(Path(__file__).resolve()), "_child", json.dumps(spec)], cwd=work, env=env,
                               capture_output=True, text=True, check=False)
    if completed.returncode != 0 or not result_path.is_file():
        raise ProfileError(f"child_{spec['mode']}_failed")
    result = json.loads(result_path.read_text(encoding="utf-8"))
    result_path.unlink()
    result["stderr_lines"] = len(completed.stderr.splitlines())
    return result


def export_commit(repository: Path, commit: str, target: Path) -> str:
    """Extract one commit's modules, tools and schemas into ``target``; returns the full hash."""
    resolved = subprocess.run(["git", "-C", str(repository), "rev-parse", "--verify", f"{commit}^{{commit}}"], capture_output=True, text=True, check=False)
    if resolved.returncode != 0:
        raise ProfileError("commit_unknown")
    full = resolved.stdout.strip()
    archive = subprocess.run(["git", "-C", str(repository), "archive", "--format=tar", full, "--", *CODE_PATHS], capture_output=True, check=False)
    if archive.returncode != 0:
        raise ProfileError("commit_export_failed")
    _private_dir(target)
    with tarfile.open(fileobj=io.BytesIO(archive.stdout)) as bundle:
        bundle.extractall(target, filter="data")
    return full


def _store_bytes(store: Path) -> int:
    wal = store.with_name(store.name + "-wal")
    return store.stat().st_size + (wal.stat().st_size if wal.is_file() else 0)


def copy_store(store: Path, target: Path) -> None:
    source = sqlite3.connect(f"file:{store}?mode=ro", uri=True, timeout=5.0)
    destination = sqlite3.connect(target)
    try:
        source.backup(destination)
    except sqlite3.OperationalError as error:
        raise ProfileError("store_busy") from error
    finally:
        destination.close()
        source.close()
    os.chmod(target, 0o600)


def _store_facts(store: Path) -> dict[str, Any]:
    connection = sqlite3.connect(f"file:{store}?mode=ro", uri=True)
    try:
        def count(sql: str) -> int | None:
            try:
                return int(connection.execute(sql).fetchone()[0])
            except sqlite3.Error:
                return None

        newest = connection.execute("SELECT status FROM runs ORDER BY run_id DESC LIMIT 1").fetchone()
        managed = "SELECT DISTINCT vendor, native_session_id AS session_id FROM outcome_events WHERE native_session_id IS NOT NULL AND vendor IS NOT NULL"
        return {
            "bytes": count("SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()"),
            "user_version": count("PRAGMA user_version"),
            "newest_run_status": str(newest[0]) if newest else None,
            "rows": {table: count(f"SELECT COUNT(*) FROM {table}") for table in ("sessions", "usage_observations", "outcome_events", "source_files")},
            "managed_sessions": count(f"SELECT COUNT(*) FROM ({managed})"),
            "managed_observation_rows": count(f"SELECT COUNT(*) FROM usage_observations JOIN ({managed}) USING(vendor, session_id)"),
        }
    finally:
        connection.close()


# The fixed top-level blocks of the telemetry-consumer-v1 view. Every other key, at any depth, may be
# a project, account, model, outcome or session identifier, so a reported path names it only as <key>.
VIEW_BLOCKS = frozenset({
    "contract", "producer", "generated_at", "scope", "pricing", "forecasting", "economics", "status", "generation",
    "projects", "period", "sources", "conflicts", "sessions", "capacity", "coverage", "attention", "units",
    "publication", "collection", "quality", "oa_attribution", "accounting", "history", "feature_history",
    "experiment", "signals", "freshness", "top_sessions",
})


def _first_difference(left: Any, right: Any, path: tuple[str | int, ...] = ()) -> tuple[str | int, ...] | None:
    """The first differing path as keys (str) and list indices (int), or None when equal."""
    if type(left) is not type(right):
        return path
    if isinstance(left, dict):
        for key in sorted(set(left) | set(right)):
            if key not in left or key not in right:
                return path + (key,)
            found = _first_difference(left[key], right[key], path + (key,))
            if found is not None:
                return found
        return None
    if isinstance(left, list):
        for index, (a, b) in enumerate(zip(left, right)):
            found = _first_difference(a, b, path + (index,))
            if found is not None:
                return found
        return None if len(left) == len(right) else path + (min(len(left), len(right)),)
    return None if left == right else path


def safe_path(path: tuple[str | int, ...]) -> str:
    """A key path that keeps list indices and the view's own block names; any other key is <key>."""
    text = "$"
    for depth, part in enumerate(path):
        if isinstance(part, int):
            text += f"[{part}]"
        else:
            text += "." + (part if depth == 0 and part in VIEW_BLOCKS else "<key>")
    return text


def parity(left: Path, right: Path) -> dict[str, Any]:
    a, b = left.read_bytes(), right.read_bytes()
    if a == b:
        return {"equal": True, "bytes": len(a), "first_difference": None}
    found = safe_path(_first_difference(json.loads(a), json.loads(b)) or ())
    print(f"parity: first differing key path {found}", file=sys.stderr)
    return {"equal": False, "bytes": [len(a), len(b)], "first_difference": found}


def _full_scans(run: dict[str, Any]) -> dict[str, Any]:
    """Executions of statements whose plan reads a table in full, and plans that sort with a temporary tree."""
    scans: dict[str, int] = {}
    sorts = 0
    for block in run.get("blocks", []):
        for statement in block["statements"]:
            for line in statement["plan"] or []:
                match = re.fullmatch(r"SCAN (\w+)(?: AS \w+)?", line)
                if match:
                    scans[match.group(1)] = scans.get(match.group(1), 0) + statement["executions"]
                if line.startswith("USE TEMP B-TREE"):
                    sorts += statement["executions"]
    return {"table_scan_executions": dict(sorted(scans.items())), "temp_sort_executions": sorts}


def _layout(state_root: Path, project_root: Path, work: Path) -> tuple[Path, Path, list[str], list[str]]:
    state, data = _private_dir(work / "state"), _private_dir(work / "data-root")
    copy_store(state_root / STORE_NAME, state / STORE_NAME)
    state_files = []
    for name in STATE_FILES:
        if (state_root / name).is_file():
            shutil.copy2(state_root / name, state / name)
            state_files.append(name)
    data_files = []
    for name in DATA_FILES:
        if (project_root / name).is_file():
            (data / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(project_root / name, data / name)
            data_files.append(name)
    return state, data, state_files, data_files


def profile(*, state_root: Path, project_root: Path, base_root: Path, base_commit: str, candidate_root: Path | None = None,
            candidate_commit: str | None = None, full_scope: dict[str, Any] | None = None, clock: dt.datetime, keep: bool = False,
            work: Path | None = None) -> dict[str, Any]:
    """Profile the start commit (and a candidate) on one private copy; returns the receipt."""
    store = state_root / STORE_NAME
    if not store.is_file():
        raise ProfileError("store_missing")
    parent = _private_dir(state_root / PROFILE_DIR)
    needed = 2 * _store_bytes(store)
    if shutil.disk_usage(parent).free < needed:
        raise ProfileError("insufficient_disk")
    work = work or Path(tempfile.mkdtemp(prefix="run-", dir=parent))
    receipt: dict[str, Any] = {"contract": RECEIPT_CONTRACT, "base_commit": base_commit, "candidate_commit": candidate_commit, "clock": _iso(clock),
                               "full_scope_measured": full_scope is not None}
    try:
        state, data, state_files, data_files = _layout(state_root, project_root, work)
        receipt.update({"state_files": state_files, "data_files": data_files, "store": _store_facts(state / STORE_NAME)})
        scopes = {"minimal": MINIMAL_SCOPE, **({"full": full_scope} if full_scope is not None else {})}
        outputs: dict[tuple[str, str], Path] = {}
        receipt["scopes"] = {name: {"keys": sorted(scope)} for name, scope in scopes.items()}

        def measure(version: str, code: Path) -> None:
            for name, scope in scopes.items():
                common = {"mode": "view", "code_root": str(code), "project_root": str(data), "state_root": str(state), "scope": scope, "clock": _iso(clock)}
                clean = _run_child({**common, "instrument": False, "output": str(work / f"{version}-{name}.json")}, work)
                traced = _run_child({**common, "instrument": True, "output": str(work / f"{version}-{name}-traced.json")}, work)
                outputs[(version, name)] = work / f"{version}-{name}.json"
                traced["self_consistent"] = parity(outputs[(version, name)], work / f"{version}-{name}-traced.json")["equal"]
                traced["scans"] = _full_scans(traced)
                receipt["scopes"][name][version] = {"total": clean["total"], "output_bytes": clean["output_bytes"], "stderr_lines": clean["stderr_lines"], "traced": traced}
            probe = _run_child({"mode": "probe", "code_root": str(code), "project_root": str(data), "state_root": str(state), "output": str(work / f"{version}-probe.json")}, work)
            if probe["exit_status"] == 0:
                try:
                    printed = json.loads((work / f"{version}-probe.json").read_text(encoding="utf-8"))
                    view = json.loads(outputs[(version, "minimal")].read_text(encoding="ascii"))
                    probe["generation_equal"] = printed.get("generation") == view.get("generation")
                except ValueError:
                    probe["generation_equal"] = False
            receipt.setdefault("probe", {})[version] = probe

        measure("base", base_root)
        if candidate_root is not None:
            receipt["migration"] = _run_child({"mode": "migrate", "code_root": str(candidate_root), "store": str(state / STORE_NAME)}, work)
            receipt["store_after_migration"] = _store_facts(state / STORE_NAME)
            measure("candidate", candidate_root)
            for name in scopes:
                receipt["scopes"][name]["parity"] = parity(outputs[("base", name)], outputs[("candidate", name)])
    finally:
        if not keep:
            shutil.rmtree(work, ignore_errors=True)
        receipt["copies_removed"] = not work.exists()
    return receipt


# --- watch: capture one scheduled consumer read under a given process ------------------------


def _children(pid: int) -> list[int]:
    found: list[int] = []
    try:
        for task in os.listdir(f"/proc/{pid}/task"):
            try:
                found += [int(item) for item in Path(f"/proc/{pid}/task/{task}/children").read_text().split()]
            except OSError:
                continue
    except OSError:
        return []
    return found


def _descendants(pid: int) -> list[int]:
    pending, seen = _children(pid), []
    while pending:
        child = pending.pop()
        if child not in seen:
            seen.append(child)
            pending.extend(_children(child))
    return seen


def _consumer_scope(pid: int) -> str | None:
    """The scope argument of a consumer child, judged from its own argument vector only."""
    try:
        argv = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
    except OSError:
        return None
    args = [item.decode("utf-8", "replace") for item in argv if item]
    if not any(Path(item).name == "consumer.py" for item in args):
        return None
    for index, item in enumerate(args):
        if item == "--scope" and index + 1 < len(args):
            return args[index + 1]
        if item.startswith("--scope="):
            return item.split("=", 1)[1]
    return None


def _process_sample(pid: int) -> dict[str, float] | None:
    try:
        values = {}
        for line in Path(f"/proc/{pid}/io").read_text().splitlines():
            key, _, number = line.partition(":")
            if key in IO_FIELDS:
                values[key] = int(number)
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    except (OSError, IndexError):
        return None
    ticks = os.sysconf("SC_CLK_TCK")
    values["cpu_seconds"] = (int(fields[11]) + int(fields[12]) + int(fields[13]) + int(fields[14])) / ticks
    values["started_ticks"] = int(fields[19])
    return values


def watch(pid: int, scope_path: Path, *, limit_seconds: float = WATCH_LIMIT_SECONDS, interval: float = 0.2) -> dict[str, Any]:
    """Sample ``pid``'s child tree until the first consumer child with a scope ends; keep its scope privately."""
    deadline = time.monotonic() + limit_seconds
    while time.monotonic() < deadline:
        if not Path(f"/proc/{pid}").exists():
            return {"status": "parent-gone", "full_scope_captured": False}
        for child in _descendants(pid):
            text = _consumer_scope(child)
            if text is None:
                continue
            last = _process_sample(child)
            first_seen = time.monotonic()
            samples = 1 if last else 0
            while True:
                time.sleep(interval)
                current = _process_sample(child)
                if current is None or (last and current["started_ticks"] != last["started_ticks"]):
                    break
                last, samples = current, samples + 1
            captured = False
            try:
                scope = json.loads(text)
                if isinstance(scope, dict):
                    _private_dir(scope_path.parent)
                    descriptor = os.open(scope_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
                    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
                        json.dump(scope, handle, sort_keys=True)
                    captured = True
            except ValueError:
                pass
            measurement = None
            if last:
                ticks = os.sysconf("SC_CLK_TCK")
                uptime = float(Path("/proc/uptime").read_text().split()[0])
                measurement = {key: int(last[key]) for key in IO_FIELDS}
                measurement["cpu_seconds"] = round(last["cpu_seconds"], 3)
                measurement["observed_seconds"] = round(time.monotonic() - first_seen, 3)
                measurement["age_at_first_sample_seconds"] = round(uptime - last["started_ticks"] / ticks - (time.monotonic() - first_seen), 3)
            return {"status": "observed", "full_scope_captured": captured, "scope_keys": sorted(scope) if captured else None,
                    "samples": samples, "interval_seconds": interval, "measurement": measurement,
                    "basis": "the child's own /proc accounting at its last sample before exit; reads after that sample are not counted"}
        time.sleep(interval)
    return {"status": "not-observed", "full_scope_captured": False}


# --- command line ------------------------------------------------------------------------------


def _write_receipt(receipt: dict[str, Any], path: Path) -> None:
    _private_dir(path.parent)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        json.dump(receipt, handle, indent=2, sort_keys=True)
        handle.write("\n")


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] == ["_child"]:
        return _child(argv[1:])
    parser = argparse.ArgumentParser(description="read-only profile of one consumer read on a private store copy")
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run", help="profile the start commit and, optionally, a candidate on one private copy")
    run.add_argument("--state-root", type=Path, default=None)
    run.add_argument("--project-root", type=Path, default=Path(__file__).resolve().parents[1], help="where the data files are copied from")
    run.add_argument("--repository", type=Path, default=Path(__file__).resolve().parents[1], help="the Git repository the commits are exported from")
    run.add_argument("--base", required=True, help="the start commit")
    run.add_argument("--candidate", default=None, help="the changed commit")
    run.add_argument("--scope-file", type=Path, default=None, help="the full scheduled scope captured by watch (default: the private captured file, when present)")
    run.add_argument("--clock", default=None, help="fixed UTC clock, ISO 8601 (default: now)")
    run.add_argument("--receipt", type=Path, default=None)
    run.add_argument("--keep", action="store_true", help="keep the copies and outputs")
    observe = sub.add_parser("watch", help="capture the first consumer child with a scope under the given process")
    observe.add_argument("--pid", type=int, required=True)
    observe.add_argument("--state-root", type=Path, default=None)
    observe.add_argument("--seconds", type=float, default=WATCH_LIMIT_SECONDS)
    observe.add_argument("--interval", type=float, default=0.2)
    observe.add_argument("--receipt", type=Path, default=None)
    args = parser.parse_args(argv)
    state_root = args.state_root or default_state_root()
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    if args.command == "watch":
        result = watch(args.pid, state_root / PROFILE_DIR / SCOPE_FILE, limit_seconds=min(args.seconds, WATCH_LIMIT_SECONDS), interval=args.interval)
        _write_receipt({"contract": RECEIPT_CONTRACT, "watch": result}, args.receipt or state_root / PROFILE_DIR / f"watch-{stamp}.json")
        print(json.dumps(result, sort_keys=True))
        return 0 if result["status"] == "observed" else 3
    clock = dt.datetime.fromisoformat(args.clock.replace("Z", "+00:00")) if args.clock else dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
    scope_path = args.scope_file or state_root / PROFILE_DIR / SCOPE_FILE
    full_scope = None
    if scope_path.is_file():
        full_scope = json.loads(scope_path.read_text(encoding="utf-8"))
        if not isinstance(full_scope, dict):
            print(json.dumps({"status": "refused", "reason": "scope_not_object"}))
            return 4
    if not (state_root / STORE_NAME).is_file():
        print(json.dumps({"status": "refused", "reason": "store_missing"}))
        return 4
    exports = Path(tempfile.mkdtemp(prefix="code-", dir=_private_dir(state_root / PROFILE_DIR)))
    try:
        base = export_commit(args.repository, args.base, exports / "base")
        candidate = export_commit(args.repository, args.candidate, exports / "candidate") if args.candidate else None
        receipt = profile(state_root=state_root, project_root=args.project_root, base_root=exports / "base", base_commit=base,
                          candidate_root=exports / "candidate" if candidate else None, candidate_commit=candidate, full_scope=full_scope,
                          clock=clock, keep=args.keep)
    except ProfileError as error:
        print(json.dumps({"status": "refused", "reason": str(error)}))
        return 4
    finally:
        shutil.rmtree(exports, ignore_errors=True)
    path = args.receipt or state_root / PROFILE_DIR / f"receipt-{stamp}.json"
    _write_receipt(receipt, path)
    failed = [name for name, scope in receipt["scopes"].items() if scope.get("parity") and not scope["parity"]["equal"]]
    print(json.dumps({"status": "parity-failed" if failed else "ok", "receipt": path.name, "failed_scopes": failed}))
    return 3 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
