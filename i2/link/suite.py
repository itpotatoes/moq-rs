"""Q8 durable accounting. W8 provides the authenticated series lock, permissions,
reaper and stage callback. No subprocess creation or implicit retry here.
"""
from dataclasses import dataclass
from pathlib import Path
import re

from i1.common import digest, encode, integer, now, require
from i1.guard import REAP_US
from i1.launch import exclusive, immutable, sync
from i2 import schema as c
from i2.entry import retention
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
    def work_deadline(self):
        # W8 may require more headroom. Preserve at least the inherited
        # supervisor reserve for termination, reaping and durable seals.
        return self.deadline-REAP_US

    @property
    def path(self):
        return self.root/self.attempt.slot.profile/str(self.attempt.number)

    def binding(self):
        require(self.root.resolve() == self.root and self.root.is_dir(), "series root")
        require(self.attempt.slot.fixture == c.Fixture.UDP and self.attempt.number in (1, 2), "suite ceiling")
        require(re.fullmatch("[a-f0-9]{64}", self.permission) and
                re.fullmatch("[a-f0-9]{64}", self.protocol), "grant hashes")
        require((self.attempt.number == 1) == (self.previous is None), "retry history")
        require(self.previous is None or re.fullmatch("[a-f0-9]{64}", self.previous), "retry digest")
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
    outcome, completed = sealed(first, grant.previous)
    require(outcome["status"] == "failed" and completed <= grant.start
            and outcome["safe"] is True and outcome["stop"] <= grant.start, "retry eligibility")
    binding = reserved["binding"]
    require(outcome["reservation"] == digest(encode(reserved)) and binding["root"] == str(grant.root)
            and binding["protocol"] == grant.protocol and binding["attempt"]["slot"] == grant.attempt.slot.as_dict()
            and binding["attempt"]["manifest_sha256"] == grant.attempt.manifest_sha256
            and binding["attempt"]["number"] == 1 and binding["permission"] != grant.permission
            and binding["attempt"]["run"] != grant.attempt.run, "retry identity")
    require(outcome["artifacts"] == artifacts(first), "first suite changed")


def reserve(grant, *, clock=now, platform=preflight, entered=None):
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
        if entered is not None:
            entered()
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


CONTROLS = ("reserved", "started", "checked",
            *(s+suffix for s in STAGES for suffix in (".intent", ".return")))


def controls(path):
    """The absent entries are part of the signed evidence, even on a crash."""
    require(path.is_dir() and not path.is_symlink(), "suite directory")
    require({p.name for p in path.iterdir()} <= {*CONTROLS, *STAGES, "outcome", "completion", "observed"},
            "unexpected suite file")
    result = {}
    for name in CONTROLS:
        p = path/name
        require(not p.is_symlink(), "aliased control")
        result[name] = digest(p.read_bytes()) if p.exists() else None
    return result


def history(grant, journal):
    """Check the ordered control prefix independently of the UDP verdicts."""
    path = grant.path
    reserved = read(path/"reserved")
    start = integer(reserved["at"], grant.start, grant.deadline-1)
    expected = dict(binding=grant.binding(), at=start, event=grant.event(None, "reserved"),
                    stages=[grant.event(s, "unstarted") for s in STAGES])
    require(encode(reserved) == encode(expected), "reservation event or binding")
    cursor = start
    running = journal["started"] is not None
    if running:
        began = read(path/"started")
        cursor = integer(began["at"], cursor, grant.deadline-1)
        require(encode(began) == encode(dict(at=cursor, event=grant.event(None, "started"))), "start event")
    for stage in STAGES:
        if journal[stage+".intent"] is None:
            require(journal[stage+".return"] is None, "return without intent")
            running = False
            continue
        intent = read(path/(stage+".intent"))
        cursor = integer(intent["at"], cursor, grant.work_deadline-1)
        require(running and encode(intent) == encode(dict(at=cursor, event=grant.event(stage, "started"))), "stage intent")
        if journal[stage+".return"] is None:
            running = False
            continue
        returned = read(path/(stage+".return"))
        cursor = integer(returned["at"], cursor, grant.deadline)
        require(set(returned) == {"at", "error"} and
                (returned["error"] is None or type(returned["error"]) is str), "stage return")
    if journal["checked"] is not None:
        require(journal["started"] is not None, "checked without start")
        cursor = integer(read(path/"checked")["at"], cursor, grant.deadline)
    return cursor


def sealed(path, signed):
    """The reviewed digest names the guard witness written after outcome fsync."""
    require(not (path/"completion").is_symlink() and not (path/"outcome").is_symlink(), "aliased seal")
    completion = read(path/"completion")
    outcome = read(path/"outcome")
    require(completion["outcome"] == digest(encode(outcome)),
            "signed outcome")
    require(outcome["controls"] == controls(path), "control history changed")
    at = integer(completion["at"], outcome["stop"], outcome["guard"]["deadline"])
    require((path/"observed").is_file() and not (path/"observed").is_symlink(), "missing completion observation")
    observed = read(path/"observed")
    require(digest(encode(observed)) == signed and observed["completion"] == digest(encode(completion)),
            "signed outcome completion observation")
    return outcome, integer(observed["at"], at, outcome["guard"]["deadline"])


def evaluate(grant, hashes, start):
    """Grade all four directories independently, including an interrupted capture."""
    results, processes, inodes = {}, set(), set()
    for stage in STAGES:
        files = hashes[stage]
        intent_file = grant.path/(stage+".intent")
        returned = grant.path/(stage+".return")
        if not intent_file.exists() and not files:
            results[stage] = dict(status="unstarted")
            continue
        finished = returned.exists()
        try:
            intent = read(intent_file)
            require(intent["event"] == grant.event(stage, "started"), "stage intent")
            data = verify_stage(grant.path/stage, grant.attempt, stage, grant.protocol, files)
            stop = read(returned)["at"] if finished else grant.deadline
            require(start <= integer(intent["at"]) <= data.first_arm <= data.trace.start
                    and data.stopped <= stop <= grant.deadline, "stage wall/order")
            require(data.process not in processes and not inodes.intersection(data.inodes), "reused proxy/socket")
            processes.add(data.process)
            inodes.update(data.inodes)
            start = data.stopped
            status = "failed" if data.trace.faults else "pending" if data.trace.pending else "passed"
            if finished and read(returned)["error"] is not None:
                status = "failed"
            results[stage] = dict(status=status, summary=digest(encode(data.summary())), stop=start,
                                  fault_count=len(data.trace.faults), pending=data.trace.pending)
        except (OSError, ValueError, KeyError, TypeError, IndexError, OverflowError, RecursionError) as exc:
            results[stage] = dict(status="failed" if finished else "interrupted", error=str(exc)[:256])
    return results


def status_of(grades, failures, safe):
    states = {v["status"] for v in grades.values()}
    if failures or not safe or states-{"passed", "pending"}:
        return "failed"
    return "pending" if "pending" in states else "passed"


def conduct(grant, capture, safe, *, clock=now):
    """W8 rechecks the same permission and work deadline at each actual spawn.
    capture(stage, directory, work_deadline_us) reaps before returning.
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
        if clock() >= grant.work_deadline:
            failures["safety"] = "cleanup reserve"
            break
        (path/stage).mkdir()
        intent = clock()
        if intent >= grant.work_deadline:
            failures["safety"] = "expired stage guard"
            break
        immutable(path/(stage+".intent"), dict(at=intent, event=grant.event(stage, "started")))
        if not safe() or clock() >= grant.work_deadline:
            failures["safety"] = "permission or clock expired during intent"
            break
        try:
            capture(stage, path/stage, grant.work_deadline)
        except Exception as exc:
            failures[stage] = str(exc)[:256]
        returned = clock()
        immutable(path/(stage+".return"), dict(at=returned, error=failures.get(stage)))
        if returned >= grant.work_deadline:
            failures["safety"] = "stage overran cleanup reserve"
            break
    hashes = artifacts(path)
    journal = controls(path)
    grades = evaluate(grant, hashes, began)
    checked = clock()
    require(began <= checked <= grant.deadline, "verification wall")
    immutable(path/"checked", dict(at=checked, grades=grades, artifacts=hashes, failures=failures,
                                   controls=journal))


def settle(grant, guard, *, clock=now):
    """W8 seals once after reap. A missed final guard check yields no signable digest."""
    path = grant.path
    reserved = read(path/"reserved")
    require(reserved["binding"] == grant.binding() and not (path/"outcome").exists(), "reservation mismatch")
    journal = controls(path)
    cursor = history(grant, journal)
    hashes = artifacts(path)
    inventory_ok = not any(files and "inventory_error" in files for files in hashes.values())
    # mkdir may precede a crash before intent fsync. No stage may write
    # evidence in that gap, or claim the supervisor's cleanup reserve.
    for s in STAGES:
        if hashes[s] and journal[s+".intent"] is None:
            inventory_ok = False
        if journal[s+".return"] and read(path/(s+".return"))["at"] >= grant.work_deadline:
            inventory_ok = False
    safe = (guard["action"] == grant.permission and guard["start"] == grant.start
            and guard["deadline"] == grant.deadline and guard["reaped"] is True
            and guard["ports_free"] is True and guard["no_veto"] is True and guard["safe"] is True)
    if journal["checked"] is not None:
        checked = read(path/"checked")
        require(hashes == checked["artifacts"] and dict(journal, checked=None) == checked["controls"],
                "stage changed before seal")
        grades, failures = checked["grades"], checked["failures"]
    else:
        failures = {"interrupted": "unfinished suite"}
        grades = evaluate(grant, hashes, reserved["at"])
        for s in STAGES:
            if journal[s+".return"]:
                error = read(path/(s+".return"))["error"]
                if error is not None:
                    failures[s] = error
    if type(guard["exit"]) is not int or guard["exit"] != 0:
        failures["worker"] = "abnormal exit"
    stop = clock()
    verified = cursor if journal["checked"] else stop
    if any(g.get("stop", 0) > verified for g in grades.values()):
        failures["order"] = "stage after verification"
    safe = safe and inventory_ok and "safety" not in failures and cursor <= stop <= grant.deadline
    status = status_of(grades, failures, safe)
    events = []
    for s in STAGES:
        state = "failed" if s in failures else grades[s]["status"]
        events.append(grant.event(s, "started" if state in ("pending", "interrupted") else state,
                                  digest(encode(hashes[s]))))

    def write(name, doc):
        # After reap the sealer is the sole writer. Charge each new inode
        # against the synced prefix, including any multiblock inventory.
        retention.check(path, suite=True, reserve=((name, len(encode(doc))),))
        return immutable(path/name, doc)

    outcome = write("outcome", dict(status=status, safe=safe, stop=stop, guard=guard,
                    reservation=digest(encode(reserved)), controls=journal, artifacts=hashes,
                    grades=grades, failures=failures, stages=events))
    completed = clock()
    require(stop <= completed <= grant.deadline, "outcome seal wall")
    signed = write("completion", dict(outcome=outcome, at=completed))
    observed = clock()
    require(completed <= observed <= grant.deadline, "completion seal wall")
    return write("observed", dict(completion=signed, at=observed))


def handoff(grant, signed_outcome, review_sha256):
    """Recompute using externally signed-off digests. W8 authenticates the reviewers."""
    require(re.fullmatch("[a-f0-9]{64}", review_sha256), "missing review")
    binding = grant.binding()
    prior(grant)
    path = grant.path
    require(not (path.parent/"2").exists() or grant.attempt.number == 2, "superseded try")
    result, _ = sealed(path, signed_outcome)
    require(result["status"] == "passed" and result["safe"] is True and not result["failures"], "signed outcome")
    reserved, started, checked = (read(path/name) for name in ("reserved", "started", "checked"))
    require(digest(encode(reserved)) == result["reservation"], "handoff reservation")
    require(history(grant, result["controls"]) <= result["stop"] <= grant.deadline
            and not checked["failures"] and all(result["controls"][s+".return"] for s in STAGES),
            "handoff history")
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
    return dict(version="mv.i2.handoff.2", binding=binding, outcome=signed_outcome, review=review_sha256,
                service=next(s.as_dict() for s in c.SERVICES if s.profile == grant.attempt.slot.profile),
                event=grant.event(None, "handoff", signed_outcome))
