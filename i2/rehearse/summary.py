"""Read-only diagnostics. Never reopen a Series using a path from retained data."""
from collections import Counter
from contextlib import contextmanager
from dataclasses import asdict
import json
import os
import re
from unittest.mock import patch

from i1 import guard
from i1.common import RUN, decode, digest, encode, require
from i1.launch import load
from i2 import cursor, plan, schema as c
from i2.entry import (authority, decision, ledger, readiness, records, release, retention,
                      review, series, setup, timeline)
from i2.link import protocol, verify

from . import LABEL
from .workspace import canonical, slot, udp


def error(exc):
    return f"{type(exc).__name__}: {exc}"[:1000]


def optional(path):
    return load(path) if path.is_file() else None


@contextmanager
def read_decision(directory, run):
    # decision.turn normally opens O_RDWR and can chmod on a lock failure.
    path = directory/decision.BASENAME
    require(not path.is_symlink(), "linked decision")
    with path.open("rb") as f:
        decision.check(f.fileno(), path)
        yield decision.history(os.pread(f.fileno(), 1025, 0), run), None


def settlement(ctx, audit, out):
    """W4 adds issues *after* setup.reconstruct. Recover the actual settlement
    operations, including the role failures recorded before the final require.
    Do not call the writer or turn a missing settlement into success.
    """
    path = ctx.directory
    doc = optional(path/"w4.settled")
    roles = doc["roles"] if doc else {}
    try:
        storage = ledger.recover(ctx, 1, doc["head"] if doc else None)
        roles = getattr(storage, "settlement", roles)
        out["pending_native_B"] = storage.pending
        require(doc and doc["attempt"] == ledger.binding(ctx, 1)
                and storage.settlement == doc["roles"] and not storage.pending
                and not storage.failed and storage.inventory.hexdigest() == doc["inventory"],
                "W4 settlement")
    except setup.BAD as exc:
        out["settlement_error"] = error(exc)
    # Include failures recorded before the settlement writer's final check.
    out["native_failures"] = {k: v["failed"] for k, v in roles.items() if "failed" in v}
    for role in out["native_failures"]:
        audit.issues.add(role, None, "gap", "native settlement")
    if "settlement_error" in out:
        audit.issues.add("launcher", None, "gap", "W4 settlement")

    # live.attempt did its readback before either derivative existed.
    original = type(path).rglob

    def before_export(directory, *args, **kwargs):
        return (p for p in original(directory, *args, **kwargs)
                if not p.relative_to(directory).parts[0].startswith("w8."))

    try:
        with patch.object(type(path), "rglob", before_export):
            out["pre_export_B"] = retention.check(path)
    except (OSError, ValueError):
        audit.issues.add("guard", None, "fault", "retained cap")


def audit_attempt(path, root, s, out):
    master = path/"archive/master.json"
    events = []
    try:
        records.launcher_rows(path/"launcher", path.name, "launcher", events.append)
    except setup.BAD as exc:
        out["launcher_error"] = error(exc)
    begin = next((data for _, _, kind, _, data in events if kind == "begin"), {})
    if master.is_file():
        B = load(master)["timeline"]["launch_us"]
        manifest = digest(master.read_bytes())
    else:
        B = begin.get("B") or (out.get("guard_end") or {}).get("B")
        manifest = begin.get("manifest")
    require(B and manifest, "no epoch or manifest for reconstruction")
    ctx = plan.Context(s, path.name, B, path)
    d = timeline.deadlines(s, B)
    handoff = None
    if "proxy" in plan.topology(s):
        handoff = (root/"readiness"/f"handoff-{s.profile}.json").read_bytes()
    lock = release.Interlock(ctx, manifest, d, root, handoff=handoff)
    with patch.object(decision, "turn", read_decision):
        audit = setup.reconstruct(lock, root, 1, complete=True)
    out["role_exits"] = {role: (dict(at_us=audit.exits[role][0], status=audit.exits[role][1])
                                if role in audit.exits else None) for role in lock.roles}
    for _, _, kind, _, data in events:
        if kind == "exit" and data.get("role") in audit.exits:
            out["role_exits"][data["role"]]["peak_B"] = data.get("rss_B")
            if data.get("stderr") is not None:
                out.setdefault("launcher_stderr", {})[data["role"]] = data["stderr"]
    try:
        settlement(ctx, audit, out)
    finally:
        out["issues"] = [dict(actor=a, at_us=t, kind=k, message=m, blocking=row in audit.blocking)
                         for row in audit.issues.rows for a, t, k, m in [row]]
        out["entry"] = audit.facts.entry
        out["audit_hold"] = audit.hold
    out["deadlines_us"] = asdict(d)
    margins = out["margins_us"] = {}
    for _, at, kind, _, data in events:
        if kind == "ready":
            margins["ready"] = d.ready-at
        if kind == "publish":
            margins["publish_sync"] = d.publish_to-data["synced"]
        if kind == "acknowledged":
            margins["extension."+data["role"]] = d.publish_to-release.EXTEND_RESERVE_US-data["accepted_us"]
    pub = optional(path/"release.json")
    if pub:
        margins.update(publish_open=pub["at"]-d.publish_from, publish_close=d.publish_to-pub["at"])
    for role in lock.roles:
        seen = optional(path/(role+".observed"))
        if seen:
            margins["observe."+role] = d.observe-seen["at"]
        if role in audit.exits:
            margins["join."+role] = d.join-audit.exits[role][0]
    end = out.get("guard_end")
    if end:
        out["guard_elapsed_us"] = end["end"]-B
        margins["reap"] = d.reap-end["end"]


def assessment(path, out):
    w5 = out["w5"] = dict(verdict=None, nonpassing_checks=[], counts={}, exercises={},
                           gap=optional(path/(review.ROLE+".gap")))
    rows = path/(review.ROLE+".rows")
    if rows.is_file():
        counts = Counter()
        with rows.open("rb") as f:
            for line in f:
                seq, at, producer, row = decode(line)
                if row.get("kind") == "Check":
                    counts[row["status"]] += 1
                    if row["status"] not in ("verified", "NA"):
                        w5["nonpassing_checks"].append(dict(seq=seq, at_us=at, producer=producer, check=row))
        w5["counts"] = dict(counts)
    if (path/review.FILE).is_file():
        with (path/review.FILE).open("rb") as f:
            doc = json.load(f)
        agg = doc["aggregate"]
        w5.update(verdict=agg["verdict"], aggregate={k: v for k, v in agg.items() if k != "checks"},
                  scoped_verdicts=dict(Counter(x["disposition"]["verdict"] for x in doc["scoped"])),
                  exercises=doc["exercises"], deviations=doc["deviations"], outcomes=doc["outcomes"],
                  actual_media_us=doc["actual_media_us"])


def samples(path, out):
    grid = records.read_samples(path)
    peaks = {}
    totals = []
    for _, row in grid:
        totals.append(sum(p["rss_B"] for p in row["processes"].values()))
        for role, info in row["processes"].items():
            peaks[role] = max(peaks.get(role, 0), info["peak_B"])
    out.update(process_peak_B=peaks, sampled_sum_peak_B=max(totals, default=None))


def stderr_files(path):
    found = {}
    for p in path.rglob("*"):
        if ("stderr" in p.name.lower() or p.suffix == ".err" or p.parent.name == "stderr") and p.is_file():
            require(not p.is_symlink(), "linked stderr")
            with p.open("rb") as f:
                f.seek(max(0, p.stat().st_size-65536))
                found[str(p.relative_to(path))] = dict(bytes=p.stat().st_size, tail=f.read().decode(errors="replace"))
    return found


def media(path, root, n):
    out = dict(path=str(path), run=path.name, issues=[], errors=[], disk_B=series.size(path))
    for key, fn in (("guard_end", lambda: optional(path/"guard.end")),
                    ("recompute", lambda: optional(path/"recompute.json")),
                    ("stderr", lambda: stderr_files(path)),
                    ("samples", lambda: samples(path, out)),
                    ("audit", lambda: audit_attempt(path, root, slot(n), out)),
                    ("review", lambda: assessment(path, out))):
        try:
            result = fn()
            if key in ("guard_end", "recompute", "stderr"):
                out[key] = result
        except Exception as exc:
            out["errors"].append([key, error(exc)])
    return out


def suite_result(root, n, result):
    path = root/"udp"/slot(n).profile/"1"
    out = dict(path=str(path), disk_B=series.size(path), stages={}, stderr=stderr_files(path))
    if result:
        out["wall_margin_us"] = readiness.ROWS[n-1].wall_us-result["elapsed_us"]
    reserved = optional(path/"reserved")
    if reserved:
        deadline = reserved["binding"]["deadline"]
        out.update(deadline_us=deadline, work_deadline_us=deadline-guard.REAP_US)
    for name in ("outcome", "checked"):
        if (path/name).is_file():
            doc = verify.read(path/name)
            out[name] = {k: v for k, v in doc.items() if k not in ("artifacts", "controls")}
    grades = out.get("outcome", out.get("checked", {})).get("grades", {})
    for stage in protocol.STAGES:
        start, stop = (optional(path/(stage+suffix)) for suffix in (".intent", ".return"))
        item = out["stages"][stage] = dict(intent=start, returned=stop, exit=None)
        if start and stop:
            item["duration_us"] = stop["at"]-start["at"]
            item["work_margin_us"] = out["work_deadline_us"]-stop["at"]
            # deployment.udp_stage raises before storing capture on nonzero exit.
            failed = re.search(r"stage exit (-?\d+) ", stop.get("error") or "")
            if failed:
                item["exit"] = int(failed.group(1))
        if (path/stage/"capture").exists():
            cap = verify.read(path/stage/"capture")
            item.update(exit=cap["exit"], start_us=cap["start"], stop_us=cap["stop"])
            if grades.get(stage, {}).get("status") != "passed" and reserved:
                try:
                    binding = reserved["binding"]
                    attempt = c.Attempt.loads(encode(binding["attempt"]))
                    trace = verify.verify_stage(path/stage, attempt, stage, binding["protocol"],
                                                verify.inventory(path/stage)).trace
                    item.update(faults=trace.faults, pending=trace.pending)
                except Exception as exc:
                    item["verification_error"] = error(exc)
    return out


def history(root):
    # Replay P/R without Cursor.status (which locks and follows the original
    # Series.root). In particular the S1 copy must never address the original.
    path = root/"history"
    lines = path.read_bytes().splitlines(keepends=True)
    cursor.check_heads(path, lines)
    sid = digest(encode([c.VERSION, "Series", decode(lines[0])]))
    with (root/"readiness/ledger").open("rb") as f:
        require(sid == decode(f.readline())["series"], "series mismatch")
    state = cursor.State(sid)
    for raw in lines[1:]:
        if raw.startswith(b"P "):
            state.reserve(cursor.Permission.loads(raw[2:]), sid)
        else:
            require(raw.startswith(b"R "), "bad cursor record")
            state.settle(cursor.AttemptResult.loads(raw[2:]))
    return state


def collect(root, case, out):
    """Write only into out, so fixture copies need no lock or scratch marker."""
    canonical(root)
    path = root/"readiness/ledger"
    lines = path.read_bytes().splitlines(keepends=True)
    cursor.check_heads(path, lines)
    led = readiness.replay([decode(row) for row in lines[1:]], False)
    out["ladder"] = led.state(bool(authority.vetoes(root)))
    out["ladder_includes_synthetic_rows"] = case.seeded
    state = history(root)
    out["cursor"] = dict(index=state.index, number=state.number, stopped=state.stopped,
                         pending=state.pending.as_dict() if state.pending else None,
                         head=state.head, next=state.next_slot.as_dict() if state.next_slot else None,
                         results=[r.as_dict() for r in state.results])
    out["attempts"] = []
    if 3 in case.rows:
        out["lifecycle_active_margin_us"] = readiness.LIFECYCLE_WALL_US-sum(led.lifecycle_spans())
    for n in case.rows:
        if n == 14:
            for p in state.attempted:
                item = dict(row="comparison", permission=p.as_dict(), **media(root/"attempts"/p.run, root, n))
                result = next((x for x in state.results if x.permission_id == p.stable_id), None)
                if result:
                    item["span_from_B_us"] = result.finished_us-p.launch_us
                    item["result"] = dict(status=result.disposition.verdict, media_us=result.actual_media_us,
                                          safe=result.safe, deviations=result.deviations)
                out["attempts"].append(item)
            continue
        if not led.begins.get(n):
            continue
        begin = led.begin_of(n, 1)
        result = next(iter(led.results.get(n, ())), None)
        review_row = next(iter(led.reviews.get(n, ())), None)
        item = dict(row=n, begin=begin, result=result, review=review_row)
        out["attempts"].append(item)
        if result:
            item["span_us"] = result["at"]-begin["at"]
        if udp(n):
            item.update(suite_result(root, n, result), handoff=led.handoffs.get(n))
        else:
            require(RUN.fullmatch(begin["run"]), "run name")
            item.update(media(path.parent/f"row-{n}"/begin["run"], root, n))
    # Never add synthetic prerequisite time to the disclosed engineering seconds.
    entered = [a for a in out["attempts"] if "w5" in a or "issues" in a]
    times = [a.get("w5", {}).get("actual_media_us", (a.get("result") or {}).get("media_us"))
             for a in entered]
    out["actual_media_us"] = None if None in times else sum(times)
    out["known_actual_media_us"] = sum(t for t in times if t is not None)
    out["unknown_duration_runs"] = [a["run"] for a, t in zip(entered, times) if t is None]
    out["entered_nominal_us"] = sum(a["deadlines_us"]["duration"] for a in entered
                                    if a.get("entry") == "yes" and "deadlines_us" in a)
    out["uncertain_runs"] = [a["run"] for a in entered if a.get("entry") not in ("yes", "no")]
    out["series_disk_B"] = series.size(root)
    return out


def write(home, out):
    """Create both reports once. Preserve links to the raw originals on overflow."""
    from .workspace import EXTRA
    out.update(label=LABEL, disk_before_summaries_B=series.size(home))
    payload = encode(out)
    if len(payload) > EXTRA//3:
        for item in out.get("attempts", []):
            w5 = item.get("w5", {})
            if w5.get("nonpassing_checks"):
                w5["nonpassing_checks"] = dict(rows=item["path"]+"/"+review.ROLE+".rows",
                    filter="Check status outside verified, NA")
        out["errors"].append("diagnostic bound exceeded, see referenced checks")
        out["exit"] = 1
        payload = encode(out)
    require(len(payload) <= EXTRA//3, "summary allocation")
    with (home/"summary.json").open("xb") as f:
        f.write(payload)
    lines = ["# "+LABEL, "", "Engineering diagnostics only. Synthetic prerequisites are excluded from "
             "the entered time below.", "",
             f"Driver exit `{out.get('exit')}` · Ladder `{out.get('ladder', {}).get('next')}` · "
             f"Cursor index `{out.get('cursor', {}).get('index')}`", "",
             f"Nominal entered µs `{out.get('entered_nominal_us')}` · "
             f"Actual media µs `{out.get('actual_media_us')}` · "
             f"Disk before reports `{out['disk_before_summaries_B']}` B", ""]
    for reason in out.get("errors", []):
        lines.append(f"- {reason}")
    if out.get("dispatches"):
        lines += ["", "## Production actions", "",
                  "| Action | Target | Exit | Elapsed µs | Grant margin µs |",
                  "| --- | --- | ---: | ---: | ---: |"]
        for call in out["dispatches"]:
            lines.append(f"| {call['action']} | {call['target']} | {call['exit']} | "
                         f"{call.get('elapsed_us')} | {call.get('grant_margin_us')} |")
        lines += ["", f"Driver peak {out.get('driver_peak_B')} B · Child peak {out.get('child_peak_B')} B · "
                  f"Q11 {out.get('q11', {}).get('verdict', 'unavailable')}"]
    for item in out.get("attempts", []):
        lines += ["", f"## Row {item['row']}", "",
                  f"Result `{(item.get('result') or {}).get('status')}` · "
                  f"W5 `{item.get('w5', {}).get('verdict')}` · "
                  f"Review `{(item.get('review') or {}).get('status')}`", ""]
        for issue in item.get("issues", []):
            level = "blocking" if issue["blocking"] else "nonblocking"
            lines.append(f"- {level} · {issue['actor']} · {issue['kind']} · {issue['message']}")
        for role, row in item.get("role_exits", {}).items():
            lines.append(f"- {role} exit `{(row or {}).get('status')}`")
        for name, row in item.get("stages", {}).items():
            lines.append(f"- {name} exit `{row['exit']}` · work margin `{row.get('work_margin_us')}` µs")
        if item.get("margins_us"):
            lines += ["", "| Deadline | Margin µs |", "| --- | ---: |"]
            for name, margin in item["margins_us"].items():
                lines.append(f"| {name} | {margin} |")
        checks = item.get("w5", {}).get("nonpassing_checks", [])
        if isinstance(checks, list) and checks:
            lines += ["", "### W5 checks needing attention", ""]
            for row in checks[:100]:
                check = row["check"]
                lines.append(f"- Row {row['seq']} · {check['status']} · {check['hook_id']} · "
                             f"{check.get('witness')} · {check.get('input_or_action')}")
            if len(checks) > 100:
                lines.append(f"- All {len(checks)} checks appear below.")
    lines += ["", "## Complete diagnostics", "", "Times and margins use monotonic microseconds. "
              "A negative margin means the deadline passed. Null means unavailable.", "", "```json"]
    with (home/"summary.md").open("xb") as f:
        f.write(("\n".join(lines)+"\n").encode())
        pretty = json.dumps(out, ensure_ascii=False, indent=2).encode()
        f.write(pretty+b"\n" if len(pretty) <= EXTRA//2 else payload)
        f.write(b"```\n")
