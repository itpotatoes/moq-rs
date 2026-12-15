"""Setup-cause audit. Reconstruct entry facts from primary evidence only.

Never reads the launcher's attempt.json summary. Sources are the launcher
journal, participant ready/closed/revoked/observed/end documents, the
publication audit, the guard's end record and the series veto folder.

An ordinary setup retry needs every one of: a clean guard end with a working
sampler and the launcher's failure status, consistent launch intent, production,
identity and revocation evidence, and complete participant records. Any
contradiction is a fault or gap, never a retry. Faults found after entry are
kept as issues and surface through `Audit.hold`.
"""
from dataclasses import dataclass, field

from i1.checker import Issues
from i1.common import decode, digest, encode, integer, require
from i1.launch import load
from i1.records import replay
from i2.validity import EntryFacts
from . import authority
from .release import EXTEND_KEYS, EXTENDED_KEYS, EXTEND_RESERVE_US, keys, publication
from .supervisor import EXTENSION, MEDIA, ORDINARY, ROLE_CAUSES

BAD = (OSError, TypeError, KeyError, IndexError, ValueError, AttributeError)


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
    begin: dict | None = None
    proxy_sha: str | None = None

    @property
    def blocking(self):
        """Every fault or gap. Nonempty means no ordinary progression from this start."""
        return tuple(x for x in self.issues.rows if x[2] in ("fault", "gap"))

    @property
    def hold(self):
        return bool(self.blocking)


def _doc(path):
    try:
        if not path.exists():
            return None
        doc = load(path)
        return doc if type(doc) is dict and doc and not path.is_symlink() else False
    except BAD:
        return False


def _canonical(path, fields):
    """A canonical document with exactly `fields`, or None (absent), or False."""
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return None
    except OSError:
        return False
    try:
        doc = decode(raw)
        return doc if encode(doc) == raw and type(doc) is dict and sorted(doc) == fields else False
    except (ValueError, TypeError):
        return False


def extensions(lock, entry, issues, complete=False, rows=None):
    """RECORD 6 decision 1 from the attempt files: a published attempt carries,
    for every media role whose `.reserved` media share exceeds its setup
    budget, the launcher's `.extend` and the role's matching `.extended`
    acknowledged no later than the release; no other role has either. With
    `complete` (a live.attempt directory) every media role has its `.reserved`."""
    path = lock.path
    try:
        release_at = load(lock.release)["at"] if entry else None
    except BAD:
        release_at = None
    requests, accepted = {}, {}
    for seq, stamp, kind, _, fields in rows or ():
        if kind in ("extend", "acknowledged"):
            store = requests if kind == "extend" else accepted
            role = fields.get("role")
            if role not in lock.roles or role in store:
                issues.add("launcher", stamp, "fault", "extension order")
            else:
                store[role] = (seq, stamp, fields)
    if list(requests) != sorted(requests):
        issues.add("launcher", None, "fault", "extension order")
    for role in lock.roles:
        doc = _doc(path/(role+".reserved")) if role in MEDIA else None
        if not doc:
            if (complete and entry and role in MEDIA) or (role not in MEDIA and
                    any((path/(role+"."+s)).exists() for s in ("extend", "extended", "reserved"))):
                issues.add(role, None, "fault", "native extension")
            continue
        try:
            due = doc.get("media_B", doc["budget_B"]) > doc["budget_B"]
            ext = _canonical(path/(role+".extend"), EXTEND_KEYS)
            ack = _canonical(path/(role+".extended"), EXTENDED_KEYS)
            if not entry and (ext is not None or ack is not None or role in requests or role in accepted):
                issues.add(role, None, "gap", "extension withheld")
            if entry and due:
                ok = (ext and ack and ext["role"] == ack["role"] == role and ext["run"] == ack["run"] == lock.ctx.run
                      and ext["from_B"] == doc["budget_B"] and ext["to_B"] == ack["to_B"] == doc["media_B"]
                      and ext["ledger"] == ack["ledger"] and type(ack["at"]) is int
                      and type(ack["to_B"]) is int and type(ext["from_B"]) is int and type(ext["to_B"]) is int
                      and authority.HEX.fullmatch(ext["ledger"])
                      and release_at is not None and lock.deadlines.publish_from <= ack["at"] <= min(
                          release_at, lock.deadlines.publish_to-EXTEND_RESERVE_US))
                if rows is not None:
                    q, sent_at, req = requests[role]
                    a, noted_at, read = accepted[role]
                    lo, hi = integer(req["request_lower_us"]), integer(read["accepted_us"])
                    ok = (ok and q < a and {k: req[k] for k in EXTEND_KEYS} == ext
                          and req["request_sha256"] == read["request_sha256"] == digest(encode(ext))
                          and read["ack_sha256"] == digest(encode(ack)) and read["request_lower_us"] == lo
                          and lock.deadlines.publish_from <= lo <= ack["at"] <= hi
                          <= lock.deadlines.publish_to-EXTEND_RESERVE_US
                          and lo <= sent_at <= hi <= noted_at <= release_at)
            elif entry:
                ok = ext is None and ack is None and role not in requests and role not in accepted
            else:
                continue
        except BAD:
            ok = False
        if not ok:
            issues.add(role, None, "fault", "native extension")


def archived(path, issues, lock=None, number=None):
    """The private input archive record (Q13, RECORD 6): retained, inside its
    bound, and every listed file present with its bytes and digest."""
    try:
        record = load(path/"archive.json")
        require(record["status"] == "retained" and record["run"] == path.name and record["files"]
                and record["bytes"] == sum(n for _, n, _ in record["files"]) <= record["bound_B"],
                "archive")
        folder = path/"archive"
        names = [n for n, _, _ in record["files"]]
        require(folder.resolve() == folder and sorted(p.name for p in folder.iterdir()) == names
                and all(p.is_file() and not p.is_symlink() for p in folder.iterdir()), "archive inventory")
        if lock:
            from .ledger import validate
            validate(lock.ctx, number, lock.meta["manifest"], {n: (folder/n).read_bytes() for n in names})
        ok = True
        for name, n, sha in record["files"]:
            raw = (path/"archive"/name).read_bytes()
            ok &= len(raw) == n and digest(raw) == sha
    except BAD:
        ok = False
    if not ok:
        issues.add("launcher", None, "gap", "private archive")


def reconstruct(lock, series_root, number=None, complete=False):
    """Return the Audit. Every unproved element stays unproved. `number` is
    the authorized try the launch intent must name; `complete` (a live.attempt
    directory) requires the private input archive record and every media
    role's `.reserved`."""
    d, path, roles = lock.deadlines, lock.path, lock.roles
    run = lock.ctx.run
    issues = Issues()
    lost = set()
    entry = publication(lock, issues, native_losses=lost)
    rows = []
    try:
        seal = replay(path/"launcher", run, "launcher", rows.append)
        intact = seal["lost"] == 0 and seal["first_loss"] is None and seal["error"] is None
    except BAD:
        seal, intact = None, False
    if not intact:
        issues.add("launcher", None, "gap", "launcher continuity")
    if complete:
        archived(path, issues, lock, number)
    spawned, failed, exits, stops, never, signals, begins, late = {}, set(), {}, [], set(), {}, [], []
    drains = []
    for _, at, kind, _, data in rows:
        try:
            if kind == "begin":
                begins.append((at, data))
            elif kind == "spawn":
                role = data["role"]
                if role not in roles or role in spawned or role in failed or not d.B <= at <= d.ready:
                    issues.add("launcher", at, "fault", "child identity")
                spawned[role] = (integer(data["pid"], 1), integer(data["start"]), at)
            elif kind == "spawn_failed":
                failed.add(data["role"])
            elif kind == "exit":
                role = data["role"]
                # The exit names the spawned generation: PID and start time (PY F7).
                require(role in spawned and role not in exits and
                        (data["pid"], data["start"]) == spawned[role][:2], "exit")
                require(type(data["status"]) is int, "exit code")
                exits[role] = (at, data["status"])
                if at > d.join:
                    issues.add(role, at, "fault", "late join")
            elif kind == "drain_conflict":
                issues.add("launcher", at, "fault", "drain conflict")
            elif kind == "drain":
                drains.append((at, data, set(exits)))
            elif kind == "never_started":
                never.add(data["role"])
            elif kind == "stop":
                stops.append(data["error"])
            elif kind == "signal":
                signals.setdefault(data["role"], []).append(data["sig"])
            elif kind == "late_join":
                late.append((at, data["pending"]))
        except BAD:
            issues.add("launcher", at, "gap", "incomplete "+kind)
    # Launch intent: one begin row naming this manifest, slot, epoch and try,
    # before any spawn (Q10).
    begin = begins[0][1] if len(begins) == 1 else None
    if begin is None:
        issues.add("launcher", None, "gap", "launch intent")
    elif not (begin.get("manifest") == lock.meta["manifest"] and begin.get("slot") == lock.ctx.slot.stable_id
              and begin.get("B") == d.B and begin.get("t0") == d.t0
              and (number is None or begin.get("number") == number)
              and all(begins[0][0] <= x[2] for x in spawned.values())):
        issues.add("launcher", begins[0][0], "fault", "launch intent")
    if set(spawned) | failed | never != set(roles) or (set(spawned) & never) or (failed & never):
        issues.add("launcher", None, "gap", "participant inventory")
    if set(exits) != set(spawned):
        issues.add("launcher", None, "fault", "unjoined participant")
    if EXTENSION in stops:
        # A withheld native extension is recorded, never an ordinary retry (RECORD 6).
        issues.add("launcher", None, "gap", "unacknowledged extension")
    extensions(lock, entry, issues, complete, rows)
    if entry:
        try:
            ((when, state, prior),) = drains
            quiet = set(state["quiet"])
            require((path/"drain").is_file() and not (path/"drain").is_symlink()
                    and d.D <= when <= d.join and state["exited"] == sorted(prior)
                    and state["quiet"] == sorted(quiet) and quiet <= (set(roles)-{"proxy"})
                    and quiet | prior == set(roles)
                    and all((path/(r+".quiet")).is_file() for r in quiet)
                    and all(exits[r][0] <= when for r in prior), "drain")
        except BAD:
            issues.add("launcher", None, "fault", "drain order")
    elif drains or (path/"drain").exists():
        issues.add("launcher", None, "fault", "unexpected drain")
    if (path/"guard.failure").exists():
        raw = (path/"guard.failure").read_bytes()
        if raw != bytes(512):
            from .channels import loss_payload
            try:
                loss_payload(raw, run)
                issues.add("proxy", None, "fault", "proxy loss")
            except BAD:
                issues.add("proxy", None, "gap", "unresolved proxy loss")
    lost.update(p.stem for p in path.glob("*.loss"))
    if (path/"proxy.fault").exists():
        lost.add("proxy")
    for role in sorted(lost):
        issues.add(role if role in roles else "launcher", None, "fault", "journal loss")
    # A recorded deadline miss is a safety disposition, never an explained exit (PY F10).
    for at, pending in late:
        issues.add("launcher", at, "fault", "late join")
    for role in signals:
        issues.add(role, None, "gap" if entry is False else "fault", "signalled participant")
    guard = _doc(path/"guard.end")
    try:
        reaped = bool(guard) and guard["reaped"] == [] and guard["reason"] == "exit" and set(exits) == set(spawned)
    except BAD:
        reaped = False
    if not guard:
        issues.add("guard", None, "gap", "guard end")
    else:
        # Every guard finding counts, not only an explicit stop (PY F6).
        try:
            if guard["stop"]:
                issues.add("guard", guard["stop"]["at"], "fault", "safety stop")
            if guard["reaped"]:
                issues.add("guard", None, "fault", "orphan descendants")
            if guard["reason"] != "exit":
                issues.add("guard", None, "fault", "guard deadline")
            if guard["sampler"] is not True:
                issues.add("guard", None, "fault", "safety sampler")
            if guard["clean"] is not True:
                issues.add("guard", None, "fault", "unclean guard end")
            if guard.get("fault") is not None:
                issues.add("guard", None, "fault", "guard fault")
            if (guard["B"], guard["reap"]) != (d.B, d.reap) or not d.B <= guard["end"] <= d.reap:
                issues.add("guard", None, "fault", "guard epoch")
            # The launcher exits 0 only after its release protocol completed and
            # 1 after a recorded stop; anything else contradicts the entry (PY F8).
            expected = {True: 0, False: 1}.get(entry)
            if guard["status"] != expected:
                issues.add("guard", None, "fault", "launcher status")
        except BAD:
            issues.add("guard", None, "gap", "guard end")
    from .records import read_samples, complete as covered
    try:
        require(guard and covered(guard, read_samples(path), d.B), "guard coverage")
    except BAD:
        issues.add("guard", None, "gap", "guard coverage")
    veto = bool(authority.vetoes(series_root)) or "veto" in stops
    ready, revoked, closed, observed, ends = {}, {}, {}, {}, {}
    for role in roles:
        doc = _doc(path/(role+".ready"))
        if doc is False:
            issues.add(role, None, "gap", "unreadable readiness")
        elif doc:
            try:
                lock.check_ready(role, doc)
                ready[role] = doc
            except BAD:
                issues.add(role, None, "fault", "invalid readiness")
        for name, store in (("revoked", revoked), ("closed", closed), ("observed", observed), ("end", ends)):
            doc = _doc(path/(role+"."+name))
            if doc is False:
                issues.add(role, None, "gap", "unreadable "+name)
            elif doc:
                store[role] = doc
    # A revocation names the generation the role announced ready (PY F7).
    valid_revocations = set()
    for role, x in revoked.items():
        try:
            binding = x["binding"]
            require(set(x) == {"binding", "at", "generation", "post"} and role in spawned
                    and binding in keys(lock.ctx.slot, role) and x["post"] is entry
                    and type(x["post"]) is bool and integer(x["generation"], 1, 2**63-1)
                    and spawned[role][2] <= integer(x["at"]) <= exits[role][0], "revocation")
            if role in ready:
                require(ready[role]["generations"][binding] == x["generation"]
                        and ready[role]["at"] <= x["at"], "ready generation")
            else:
                require(binding in ("upload", "0/session", "1/session", "2/session") and entry is False, "arm")
                arm = load(path/(role+".arm."+binding.split("/")[0]))
                require(arm == dict(version="mv.i2.arm.1", run=run, role=role, binding=binding,
                                    generation=x["generation"], at=integer(arm["at"], spawned[role][2], x["at"]))
                        and type(arm["generation"]) is int, "arm generation")
            valid_revocations.add(role)
        except BAD:
            issues.add(role, None, "fault", "stale revocation")
    for role in set(closed) | set(observed) | set(ends) | set(ready):
        if role not in spawned or (role in closed and (role in observed or role in ends or entry)):
            issues.add(role, None, "fault", "contradictory participant")
    crash = False
    for role, (pid, start, at) in spawned.items():
        exit_at, status = exits.get(role, (None, None))
        sealed = closed.get(role)
        if sealed is not None:
            # The zero-production seal names this run and role and precedes the exit.
            good = (set(sealed) == {"run", "role", "at", "released", "generated", "cause"}
                    and type(sealed["at"]) is int and type(sealed["generated"]) is int
                    and sealed.get("run") == run and sealed.get("role") == role
                    and sealed.get("released") is False and sealed.get("generated") == 0
                    and sealed.get("cause") in ROLE_CAUSES and at <= sealed.get("at", -1)
                    and (exit_at is None or sealed["at"] <= exit_at))
            if not good:
                issues.add(role, None, "fault", "closed generator")
        elif entry is False and role not in ends:
            # No seal: neither an ordinary cause nor zero production is proved.
            crash = True
            issues.add(role, None, "gap", "unsealed participant")
        if status not in (None, 0):
            crash = True
            issues.add(role, None, "fault" if entry else "gap", "unexplained exit")
    valid_ends = {}
    for role, e in ends.items():
        if (e.get("run") == run and e.get("role") == role and e.get("released") is True
                and type(e.get("generated")) is int and e["generated"] >= 0
                and type(e.get("at")) is int and d.t0 <= e["at"] <= exits.get(role, (-1,))[0]
                and set(e) == {"run", "role", "at", "released", "generated"} |
                    ({"through_us"} if role != "proxy" and e["generated"] else set())
                and ("through_us" not in e or type(e["through_us"]) is int
                     and d.t0 <= e["through_us"] <= e["at"])
                and (role != "relay" or len(roles) == 3 or e["generated"] == 0)):
            valid_ends[role] = e
        else:
            issues.add(role, None, "fault", "end record")
    if entry is False:
        # Production evidence contradicts a withheld release (PY F7).
        for role in ends:
            issues.add(role, None, "fault", "production without release")
    elif entry is True:
        # Every participant that entered must account for its production (PY F8).
        for role in spawned:
            if role not in ends:
                issues.add(role, None, "gap", "missing end")
    proxy_sha = None
    if "proxy" in spawned:
        try:
            from i2 import schema as c
            from i2.link import capture
            process, = [x["process"] for _, _, k, _, x in rows if k == "spawn" and x["role"] == "proxy"]
            if entry and "proxy" in valid_ends:
                att = c.Attempt(lock.ctx.slot, begin["number"], run, lock.meta["manifest"])
                pin = decode(lock.handoff)["binding"]["protocol"]
                proxy_sha = capture.assemble(path, att, d, process, *exits["proxy"], ends["proxy"], pin)
            elif entry is False and closed.get("proxy", {}).get("cause") != "bind":
                x = capture.facts(path, run, process, "withheld")
                require(x["granted_sends_after_t0"] == 0 and x["finish"][1] == 0
                        and x["finish"][0] == x["arm"]["inode"] and x["finish"][2] <= x["stop"]
                        <= closed["proxy"]["at"], "withheld cutoff")
                for r in ("relay", "v0"):
                    if r in spawned:
                        require(closed[r]["at"] <= x["finish"][2], "sender fence")
                    else:
                        marker = load(path/"proxy.unstarted")
                        require(r == "v0" and r in never and marker == dict(version="mv.i2.unstarted.1",
                                run=run, role=r, at=integer(marker["at"], d.B, load(path/"withheld")["at"])),
                                "unstarted sender")
        except BAD:
            issues.add("proxy", None, "gap", "proxy capture")
    cause = None
    if entry is False:
        missing = [r for r in spawned if r not in ready]
        pre = [r for r, x in revoked.items() if x.get("post") is False and r in valid_revocations]
        early = [r for r in spawned if r in closed and closed[r].get("cause") in ("bind", "handshake", "setup")]
        found = set()
        if failed or early:
            if not (pre and set(early) <= set(pre) and stops in (["readiness"], ["revoked"])):
                found.add("setup")
        if missing and (not early or set(missing) <= set(pre)):
            found.add("readiness")
        if pre and stops != ["readiness"] and (not early or stops == ["revoked"]):
            found.add("revoked")
        cause = stops[0] if len(stops) == 1 else None
        concordant = cause in ORDINARY and cause in found and not (found - {cause, "readiness"})
        if not concordant:
            issues.add("launcher", None, "gap", "unproved setup cause")
    ordinary = (entry is False and intact and cause in ORDINARY and not crash and not veto and
                not any(x[2] in ("fault", "gap") for x in issues.rows))
    if entry is False:
        zero = all(r in closed for r in spawned) and not observed and not ends
    else:
        zero = (bool(entry) and bool(valid_ends) and set(valid_ends) == set(ends)
                and not closed and all(valid_ends.get(r, {}).get("generated") == 0 for r in roles if r != "proxy"))
    possible = entry is None or lock.staged.exists() and not lock.release.exists()
    label = {True: "yes", False: "no", None: "unknown"}[entry]
    facts = EntryFacts(label, entry is False and (path/"withheld").exists(), zero, ordinary, reaped,
                       possible, veto, False)
    return Audit(facts, cause, issues, spawned, tuple(sorted(never)), exits, ends, intact, begin, proxy_sha)
