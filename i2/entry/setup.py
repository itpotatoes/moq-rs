"""Setup-cause audit. Reconstruct entry facts from primary evidence only.

Never reads the launcher's attempt.json summary. Sources are the launcher
journal, participant ready/closed/revoked/observed/end documents, the
publication audit, the guard's end record and the series veto folder.
"""
from dataclasses import dataclass, field

from i1.checker import Issues
from i1.common import integer, require
from i1.launch import load
from i1.records import replay
from i2.validity import EntryFacts
from . import authority
from .release import GRANT, keys, publication, sessions
from .supervisor import ORDINARY, ROLE_CAUSES

BAD = (OSError, TypeError, KeyError, IndexError, ValueError)


@dataclass
class Audit:
    facts: EntryFacts
    cause: str | None
    issues: Issues
    spawned: dict = field(default_factory=dict)
    never_started: tuple = ()
    exits: dict = field(default_factory=dict)
    ends: dict = field(default_factory=dict)
    journal_intact: bool = False


def _doc(path):
    try:
        return load(path) if path.exists() else None
    except BAD:
        return False


def reconstruct(lock, series_root):
    """Return the Audit. Every unproved element stays unproved."""
    d, path, roles = lock.deadlines, lock.path, lock.roles
    issues = Issues()
    entry = publication(lock, issues)
    rows = []
    try:
        seal = replay(path/"launcher", lock.ctx.run, "launcher", rows.append)
        intact = seal["lost"] == 0 and seal["first_loss"] is None and seal["error"] is None
    except BAD:
        seal, intact = None, False
    if not intact:
        issues.add("launcher", None, "gap", "launcher continuity")
    spawned, failed, exits, stops, never, signals = {}, set(), {}, [], set(), {}
    for _, at, kind, _, data in rows:
        try:
            if kind == "spawn":
                role = data["role"]
                if role not in roles or role in spawned or role in failed or not d.B <= at <= d.ready:
                    issues.add("launcher", at, "fault", "child identity")
                spawned[role] = (integer(data["pid"], 1), integer(data["start"]), at)
            elif kind == "spawn_failed":
                failed.add(data["role"])
            elif kind == "exit":
                role = data["role"]
                require(role in spawned and role not in exits and data["pid"] == spawned[role][0], "exit")
                exits[role] = (at, data["status"])
            elif kind == "never_started":
                never.add(data["role"])
            elif kind == "stop":
                stops.append(data["error"])
            elif kind == "signal":
                signals.setdefault(data["role"], []).append(data["sig"])
        except BAD:
            issues.add("launcher", at, "gap", "incomplete "+kind)
    if set(spawned) | failed | never != set(roles) or (set(spawned) & never) or (failed & never):
        issues.add("launcher", None, "gap", "participant inventory")
    if set(exits) != set(spawned):
        issues.add("launcher", None, "fault", "unjoined participant")
    guard = _doc(path/"guard.end")
    reaped = bool(guard) and guard["reaped"] == [] and guard["reason"] == "exit" and set(exits) == set(spawned)
    if not guard:
        issues.add("guard", None, "gap", "guard end")
    elif guard["stop"]:
        issues.add("guard", guard["stop"]["at"], "fault", "safety stop")
    elif guard["reaped"]:
        issues.add("guard", None, "fault", "orphan descendants")
    veto = bool(authority.vetoes(series_root)) or "veto" in stops
    ready, revoked, closed, observed, ends = {}, {}, {}, {}, {}
    for role in roles:
        doc = _doc(path/(role+".ready"))
        if doc:
            ok = (doc.get("role") == role and doc.get("run") == lock.ctx.run and doc.get("t0") == d.t0
                  and set(doc.get("generations", ())) == set(keys(lock.ctx.slot, role))
                  and doc.get("grants") == [GRANT]*sessions(lock.ctx.slot, role)
                  and d.B <= doc.get("at", -1) <= d.ready
                  and (role != "proxy" or (lock.qualified is not None and
                                           doc["generations"]["qualified"] == lock.qualified)))
            if ok:
                ready[role] = doc
            else:
                issues.add(role, None, "fault", "invalid readiness")
        for name, store in (("revoked", revoked), ("closed", closed), ("observed", observed), ("end", ends)):
            doc = _doc(path/(role+"."+name))
            if doc is False:
                issues.add(role, None, "gap", "unreadable "+name)
            elif doc:
                store[role] = doc
    crash = False
    for role, (pid, start, at) in spawned.items():
        status = exits.get(role, (None, None))[1]
        sealed = closed.get(role)
        if sealed is not None:
            good = (sealed.get("run") == lock.ctx.run and sealed.get("role") == role
                    and sealed.get("released") is False and sealed.get("generated") == 0
                    and sealed.get("cause") in ROLE_CAUSES and at <= sealed.get("at", -1))
            if not good:
                issues.add(role, None, "fault", "closed generator")
        elif entry is False and role not in ends:
            # No seal: neither an ordinary cause nor zero production is proved.
            crash = True
            issues.add(role, None, "gap", "unsealed participant")
        if status not in (None, 0) and not (status < 0 and -status in signals.get(role, ())):
            if sealed is None or status > 0:
                crash = True
                issues.add(role, None, "fault" if entry else "gap", "unexplained exit")
    cause = None
    if entry is False:
        missing = [r for r in spawned if r not in ready]
        pre = [r for r, x in revoked.items() if x.get("post") is False]
        early = [r for r in spawned if r in closed and closed[r].get("cause") in ("bind", "handshake", "setup")]
        found = set()
        if failed or early:
            found.add("setup")
        if missing and not early:
            found.add("readiness")
        if pre:
            found.add("revoked")
        cause = stops[0] if len(stops) == 1 else None
        concordant = cause in ORDINARY and cause in found and not (found - {cause, "readiness"})
        if not concordant:
            issues.add("launcher", None, "gap", "unproved setup cause")
    ordinary = (entry is False and intact and cause in ORDINARY and not crash and not veto and
                not any(x[2] in ("fault", "gap") for x in issues.rows))
    if entry is False:
        zero = all(r in closed for r in spawned) and not observed
    else:
        zero = bool(entry) and all(ends.get(r, {}).get("generated") == 0 for r in roles) and bool(ends)
    possible = entry is None or lock.staged.exists() and not lock.release.exists()
    label = {True: "yes", False: "no", None: "unknown"}[entry]
    facts = EntryFacts(label, entry is False and (path/"withheld").exists(), zero, ordinary, reaped,
                       possible, veto, False)
    return Audit(facts, cause, issues, spawned, tuple(sorted(never)), exits, ends, intact)
