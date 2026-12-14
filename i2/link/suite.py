"""Q8 durable accounting. W8 provides the authenticated series lock, permissions,
reaper and stage callback. No subprocess creation or implicit retry here.
"""
from dataclasses import dataclass
from pathlib import Path
import re

from i1.common import digest, encode, integer, now, require
from i1.launch import exclusive, immutable, sync
from i2 import schema as c
from .protocol import STAGES, WALL, READBACK, REQUEST, preflight
from .verify import inventory, read, verify_stage


@dataclass(frozen=True)
class Grant:
    root: Path                  # W8 canonical series UDP directory
    attempt: c.Attempt
    protocol: str               # digest of protocol() under the reviewed inventory
    permission: str             # action-specific review digest
    previous: str | None        # digest of failed first outcome, or None
    start: int                  # outer guard clock, before preflight

    @property
    def deadline(self):
        return self.start+WALL

    @property
    def path(self):
        return self.root/self.attempt.slot.profile/str(self.attempt.number)

    def binding(self):
        require(self.root.resolve() == self.root and self.root.is_dir(), "series root")
        require(self.attempt.slot.fixture == c.Fixture.UDP and self.attempt.number in (1, 2), "suite ceiling")
        require(re.fullmatch("[a-f0-9]{64}", self.permission) and
                re.fullmatch("[a-f0-9]{64}", self.protocol), "grant hashes")
        require((self.attempt.number == 1) == (self.previous is None), "retry history")
        return dict(root=str(self.root), attempt=self.attempt.as_dict(), protocol=self.protocol,
                    permission=self.permission, previous=self.previous, start=integer(self.start),
                    deadline=self.deadline, preflight=[REQUEST, READBACK])

    def event(self, stage, status, evidence=None):
        return c.Suite(self.attempt.slot.profile, self.attempt.number, stage, status,
                       self.protocol, evidence).as_dict()


def prior(grant):
    if grant.attempt.number == 1:
        return
    first = grant.path.parent/"1"
    reserved = read(first/"reserved")
    outcome = read(first/"outcome")
    require(digest(encode(outcome)) == grant.previous and outcome["status"] == "failed"
            and outcome["safe"] is True and outcome["stop"] <= grant.start, "retry eligibility")
    binding = reserved["binding"]
    require(outcome["reservation"] == digest(encode(reserved)) and binding["root"] == str(grant.root)
            and binding["protocol"] == grant.protocol and binding["attempt"]["slot"] == grant.attempt.slot.as_dict()
            and binding["attempt"]["number"] == 1 and binding["permission"] != grant.permission
            and binding["attempt"]["run"] != grant.attempt.run, "retry identity")
    require(outcome["artifacts"] == artifacts(first), "first suite changed")


def reserve(grant, *, clock=now, platform=preflight):
    """Call once under the action's W8 guard, before any stage spawn."""
    binding = grant.binding()
    with exclusive(grant.root/"udp.lock"):
        parent = grant.path.parent
        parent.mkdir(exist_ok=True)
        require(parent.resolve() == parent and set(x.name for x in parent.iterdir()) ==
                (set() if grant.attempt.number == 1 else {"1"}), "suite already spent or discontinuous")
        prior(grant)
        actual = None
        try:
            actual = platform()
            require(encode(actual) == encode([REQUEST, READBACK]), "unbound buffer")
        except Exception as exc:
            immutable(grant.root/("blocked-"+grant.attempt.run),
                      dict(binding=binding, actual=actual, blocked=str(exc), at=clock()))
            raise
        at = clock()
        require(grant.start <= at < grant.deadline, "guard wall")
        # mkdir is the exclusive spend. A crash before 'reserved' still leaves
        # a counted, unresolved directory. Never launch into an existing one.
        grant.path.mkdir()
        sync(parent)
        immutable(grant.path/"reserved", dict(binding=binding, at=at,
                  event=grant.event(None, "reserved"), stages=[grant.event(s, "unstarted") for s in STAGES]))


def artifacts(path):
    result = {}
    for s in STAGES:
        directory = path/s
        try:
            result[s] = inventory(directory) if directory.exists() or directory.is_symlink() else None
        except (OSError, ValueError) as exc:
            # Preserve the offending path for review, do not block other stages.
            result[s] = {"inventory_error": str(exc)[:256]}
    return result


def evaluate(grant, hashes, start):
    """Re-evaluate all four stages even on damage. No summary is a substitute for replay."""
    results, processes, inodes = {}, set(), set()
    for stage in STAGES:
        files = hashes[stage]
        if files is None:
            results[stage] = dict(status="unstarted")
            continue
        try:
            intent = read(grant.path/(stage+".intent"))
            require(intent["event"] == grant.event(stage, "started"), "stage intent")
            data = verify_stage(grant.path/stage, grant.attempt, stage, grant.protocol, files)
            require(start <= data.trace.start and grant.start <= integer(intent["at"]) <= data.trace.start
                    and data.stopped <= grant.deadline, "stage wall/order")
            require(data.process not in processes and not inodes.intersection(data.inodes), "reused proxy/socket")
            processes.add(data.process)
            inodes.update(data.inodes)
            start = data.stopped
            status = "failed" if data.trace.faults else "pending" if data.trace.pending else "passed"
            results[stage] = dict(status=status, intent=digest(encode(intent)), summary=digest(encode(data.summary())), stop=start,
                                  fault_count=len(data.trace.faults), pending=data.trace.pending)
        except (OSError, ValueError, KeyError, TypeError, IndexError, OverflowError, RecursionError) as exc:
            results[stage] = dict(status="failed", error=str(exc)[:256])
    return results


def status_of(grades, failures, safe):
    states = {v["status"] for v in grades.values()}
    if failures or not safe or states-{"passed", "pending"}:
        return "failed"
    return "pending" if "pending" in states else "passed"


def conduct(grant, capture, safe, *, clock=now):
    """Only the holder of a new reservation may start. Re-entry cannot resume a fragment.

    capture(stage, directory, deadline_us) must reap the stage, fail by exception
    and preserve partial files. safe() includes permission, veto, resource and
    child checks. W8 fences dead workers independently, then calls settle.
    """
    path = grant.path
    reserved = read(path/"reserved")
    require(reserved["binding"] == grant.binding() and not (path/"outcome").exists(), "reservation mismatch")
    began = clock()
    require(reserved["at"] <= began < grant.deadline, "suite wall")
    immutable(path/"started", dict(at=began, event=grant.event(None, "started")))
    failures = {}
    for stage in STAGES:
        if not safe():
            failures["safety"] = "veto or unsafe continuation"
            break
        if clock() >= grant.deadline:
            break
        (path/stage).mkdir()
        intent = clock()
        if intent >= grant.deadline:
            failures["safety"] = "expired stage guard"
            break
        immutable(path/(stage+".intent"), dict(at=intent, event=grant.event(stage, "started")))
        try:
            capture(stage, path/stage, grant.deadline)
        except Exception as exc:
            failures[stage] = str(exc)[:256]
    hashes = artifacts(path)
    grades = evaluate(grant, hashes, began)
    checked = clock()
    require(began <= checked <= grant.deadline, "verification wall")
    immutable(path/"checked", dict(at=checked, grades=grades, artifacts=hashes, failures=failures))


def settle(grant, guard, *, clock=now):
    """Seal once under W8's outer guard. Preserve interruptions, never synthesize a pass."""
    path = grant.path
    reserved = read(path/"reserved")
    require(reserved["binding"] == grant.binding() and not (path/"outcome").exists(), "reservation mismatch")
    hashes = artifacts(path)
    inventory_ok = not any(files and "inventory_error" in files for files in hashes.values())
    failures = {}
    grades = {s: dict(status="unstarted" if hashes[s] is None else "failed") for s in STAGES}
    safe = (guard["action"] == grant.permission and guard["start"] == grant.start
            and guard["deadline"] == grant.deadline and guard["reaped"] is True
            and guard["ports_free"] is True and guard["no_veto"] is True and guard["safe"] is True)
    if (path/"checked").exists():
        checked = read(path/"checked")
        require(hashes == checked["artifacts"], "stage changed before seal")
        grades, failures = checked["grades"], checked["failures"]
        if any(g.get("stop", 0) > checked["at"] for g in grades.values()):
            failures["order"] = "stage after verification"
    else:
        failures["interrupted"] = "unfinished suite"
    if type(guard["exit"]) is not int or guard["exit"] != 0:
        failures["worker"] = "abnormal exit"
    stop = clock()
    safe = safe and inventory_ok and "safety" not in failures and reserved["at"] <= stop <= grant.deadline
    status = status_of(grades, failures, safe)
    events = []
    for s in STAGES:
        state = "failed" if s in failures else grades[s]["status"]
        events.append(grant.event(s, "started" if state == "pending" else state, digest(encode(hashes[s]))))
    return immutable(path/"outcome", dict(status=status, safe=safe, stop=stop, guard=guard,
                     reservation=digest(encode(reserved)), artifacts=hashes, grades=grades,
                     failures=failures, stages=events))


def handoff(grant, signed_outcome, review_sha256):
    """Recompute using externally signed-off digests. W8 authenticates the reviewers."""
    require(re.fullmatch("[a-f0-9]{64}", review_sha256), "missing review")
    binding = grant.binding()
    prior(grant)
    path = grant.path
    require(not (path.parent/"2").exists() or grant.attempt.number == 2, "superseded try")
    reserved, started, checked, result = (read(path/name) for name in ("reserved", "started", "checked", "outcome"))
    require(digest(encode(result)) == signed_outcome and result["status"] == "passed" and result["safe"] is True
            and not result["failures"] and not checked["failures"], "signed outcome")
    require(reserved["binding"] == binding and digest(encode(reserved)) == result["reservation"]
            and grant.start <= reserved["at"] <= started["at"] <= checked["at"] <= result["stop"] <= grant.deadline,
            "handoff wall/binding")
    guard = result["guard"]
    expected = dict(action=grant.permission, start=grant.start, deadline=grant.deadline, exit=0,
                    reaped=True, ports_free=True, no_veto=True, safe=True)
    require(encode(guard) == encode(expected), "action guard")
    require(result["stages"] == [grant.event(s, "passed", digest(encode(result["artifacts"][s]))) for s in STAGES],
            "stage history")
    files = artifacts(path)
    grades = evaluate(grant, files, started["at"])
    require(files == checked["artifacts"] == result["artifacts"] and grades == result["grades"] == checked["grades"]
            and all(row["status"] == "passed" and row["stop"] <= checked["at"] for row in grades.values()),
            "independent stage verification")
    return dict(version="mv.i2.handoff.1", binding=binding, outcome=signed_outcome, review=review_sha256,
                service=next(s.as_dict() for s in c.SERVICES if s.profile == grant.attempt.slot.profile),
                event=grant.event(None, "handoff", signed_outcome))
