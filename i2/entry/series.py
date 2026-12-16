"""156-slot comparison runner over the W1 cursor. One authorized step per call.

The runner never loops. A step requires the adopted readiness ladder of the
same series root and its frozen inputs (LD F4, F9) and a closed rows 9-12
storage check (RECORD 6 decision 3). Everything that can refuse
does so before the step's authorization is spent: the Q13 storage quota of the
whole remaining series with the actual common bytes (LD F10), the native
budget admission and the W4 native reservations (PY F14). The attempt runs
once in the cursor-reserved directory; W8 itself replays an entered attempt
through W5 and binds the single disposition, so a callback cannot hand back a
disposition of its own. Veto halts and is recorded.
"""
from dataclasses import replace
import os
from pathlib import Path
import resource

from i1.common import digest, encode, integer, now, require
from i2 import cursor, order, schema as c
from i2.capture.storage import Caps, Remaining, Storage
from i2.validity import reduce_attempt, scope
from . import authority, live, progression, readiness, records

# RECORD 8 amends S for both admission and the series ledger.
CAPS = Caps()
COMMON_TAIL = 64 << 10  # consumed, bootstrap, P/R and witness append blocks

CEILINGS = dict(slots=156, references=18, tries=468, scheduled_s=2184, readiness_s=62, total_s=2246)


def ceilings():
    slots = order.comparison()
    refs = sum(a.slot.arm == c.Arm.L1 for a in slots)
    require(len(slots) == CEILINGS["slots"] and refs == CEILINGS["references"]
            and 3*len(slots) == CEILINGS["tries"] and 14*len(slots) == CEILINGS["scheduled_s"]
            and CEILINGS["scheduled_s"]+CEILINGS["readiness_s"] == CEILINGS["total_s"] <= 2700, "ceilings")
    return dict(CEILINGS)


def remaining(state):
    """Starts left including the current slot (Q13): slots with 3, 2 or 1 starts."""
    left = len(order.comparison()) - state.index
    if state.stopped or left <= 0:
        return Remaining((0, 0, 0), 0, 0)
    n = integer(state.number, 1, 3)
    return Remaining((left-1+(n == 1), int(n == 2), int(n == 3)), 0, 0)


def tries_left(state):
    """Executable starts left (LD F20): three for every later slot and the
    current slot's unused tries; none once the series stopped or completed."""
    left = len(order.comparison()) - state.index
    if state.stopped or left <= 0:
        return 0
    return 3*(left-1) + 4-integer(state.number, 1, 3)


def charged(p):
    """Bytes a file holds against Q13: the larger of its logical and allocated size (LD F10)."""
    st = p.lstat()
    return max(st.st_size, st.st_blocks*512)


def size(path):
    return sum(charged(p) for p in Path(path).rglob("*") if not p.is_symlink() and p.is_file())


def common_used(root):
    """Q13 common bytes of the series root: everything except the attempt-scoped
    directories (comparison attempts, readiness media attempts and UDP suite
    tries), which carry their own caps (LD F10)."""
    root = Path(root)
    total = 0
    for p in root.rglob("*"):
        rel = p.relative_to(root).parts
        scoped = (rel[0] == "attempts" or (rel[0] == "readiness" and len(rel) >= 3 and rel[1].startswith("row-"))
                  or (rel[0] == "udp" and len(rel) >= 3 and rel[2].isdigit()))
        if not scoped and not p.is_symlink() and p.is_file():
            total += charged(p)
    return total


def host(root):
    """This host's fresh capacity evidence: free bytes under the series root,
    available memory and this process's resident set."""
    fs = os.statvfs(root)
    available = next(int(s.split()[1])*1024 for s in Path("/proc/meminfo").read_text().splitlines()
                     if s.startswith("MemAvailable:"))
    return fs.f_bavail*fs.f_frsize, available, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024


def release_check(storage, rest, host):
    """The interlock's resource readback: W4 quota with release=True, immediately
    before a possible publication, for exactly one attempt."""
    def check():
        return storage.quota(rest, *host(), release=True).as_dict()
    return check


def media(bindings, host, clock=now, admission=None):
    """The comparison attempt callback over frozen bindings (FIXPY1 deferred 5):
    one live attempt in the cursor-reserved directory with the pre-spend
    storage and reservations, then the W8 derivative export. `admission` is
    the same test-only replacement as in `Runner.step`."""
    def run(reservation, storage, rest, authorization, reservations):
        p, ctx = reservation.permission, reservation.context
        root = Path(reservation.series.root)
        handoff = None
        from i2 import plan
        if "proxy" in plan.topology(ctx.slot):
            handoff = readiness.Ladder(root, reservation.series.stable_id).handoff_document(ctx.slot.profile)
        att, d, audit, end = live.attempt(ctx.directory, ctx.slot, p.number, p.run, B=ctx.launch_us, prepare=bindings.prepare,
                                          command=bindings.command, series_root=root,
                                          precheck=release_check(storage, rest, host),
                                          material=bindings.material, ports=bindings.ports, clock=clock,
                                          gauge=bindings.gauge, handoff=handoff, storage=storage,
                                          authorization=authorization, reserved=True, reservations=reservations,
                                          **({} if admission is None else dict(admission=admission)))
        try:
            journal = records.write(att, ctx.directory, root, authorization=authorization, facts=audit.facts)
        except records.ExportGap as gap:
            journal = gap
        return att, d, audit, end, journal
    return run


class Runner:
    def __init__(self, series, caps=CAPS):
        require(type(series) is cursor.Series and type(caps) is Caps, "typed series")
        ceilings()
        self.series, self.caps = series, caps
        self.cursor = cursor.Cursor(series)
        self.root = Path(series.root)

    def common_used(self):
        return common_used(self.root)

    def inventory(self):
        state = self.cursor.status()
        inv = state.inventory()
        inv.update(ceilings=ceilings(), tries_left=tries_left(state),
                   common_B=self.common_used(), vetoes=list(authority.vetoes(self.root)))
        require(inv["attempts"] <= CEILINGS["tries"] and inv["entered"] <= CEILINGS["slots"], "ceiling breach")
        return inv

    def veto(self, permission):
        """Record a manual veto in the locked attempt history. It grants nothing."""
        require(permission.veto is True and authority.vetoes(self.root), "recorded veto")
        return self.cursor.step(permission, lambda reservation: None)

    def step(self, permission, authorization_sha256, inputs_sha256, attempt, host, replay, *, clock=now,
             admission=None):
        """attempt(reservation, storage, rest, authorization, reservations) ->
        (attempt, deadlines, audit, guard_end, journal or ExportGap), called at
        most once; replay(reservation, attempt, audit, journal) -> (W5 replay,
        endpoints) for an entered or possibly entered attempt. `admission` is a
        test-only replacement for `live.admit`; i2_run.py never reaches this."""
        require(not permission.veto and not authority.vetoes(self.root), "vetoed")
        frozen = readiness.adopted(self.root, self.series.stable_id)
        require(inputs_sha256 == frozen, "inputs are not the adopted freeze")
        # RECORD 6 decision 3: no comparison slot is spent while the rows 9-12 storage check is open.
        readiness.storage_check(self.root, self.series.stable_id)
        scope_ = dict(action="comparison_step", target=permission.slot_id, attempt=permission.number,
                      series_id=self.series.stable_id, inputs_sha256=inputs_sha256)
        a = authority.verify(self.root, authorization_sha256, clock=clock, **scope_)
        require(a.review_sha256 == permission.review_sha256, "review binding")
        state = self.cursor.status(permission.previous)
        slot = state.next_slot
        require(slot is not None and slot.stable_id == permission.slot_id, "slot order")
        rest = remaining(state)
        storage = Storage(self.caps, common_used=self.common_used())
        storage.quota(rest, *host())
        reservations = live.reserve(storage, slot, permission.run, (admission or live.admit)(slot))
        def spend(reserved, intent):
            # The cursor revalidates the exact head, order, try, overlap and identities
            # under flock before we reach this point. Publication never slides B.
            require(reserved.pending == permission and remaining(reserved) == rest, "reservation drift")
            require(readiness.adopted(self.root, self.series.stable_id) == frozen, "freeze drift")
            readiness.storage_check(self.root, self.series.stable_id)
            from . import history
            ladder = readiness.Ladder(self.root, self.series.stable_id)
            require(permission.run not in ladder.ledger().runs and not any(
                row.get("review") == permission.review_sha256 for row in ladder.records()), "reused identity")
            history.comparison(self.root, self.series.stable_id, reserved, frozen, permission)
            require(self.common_used()+COMMON_TAIL <= self.caps.common, "common reservation")

            def commit(grant, at):
                require(grant.review_sha256 == permission.review_sha256, "review drift")
                require(permission.launch_us >= at+live.COMPARISON_LEAD_US, "insufficient bootstrap lead")
                intent()

            authority.consume(self.root, authorization_sha256, clock=clock, intent=commit, **scope_)

        def callback(reservation):
            att, d, audit, end, journal = attempt(reservation, storage, rest, authorization_sha256, reservations)
            from .timeline import deadlines
            require(d == deadlines(slot, permission.launch_us) and att.run == permission.run and
                    att.number == permission.number and att.slot == slot, "reserved epoch or attempt drift")
            facts, deviations = audit.facts, []
            if audit.hold:
                deviations.append("audit_hold")
            gap = isinstance(journal, records.ExportGap)
            if gap:
                deviations.append("export_gap")
                evidence = digest(encode(dict(run=att.run, export=journal.cause)))
            else:
                evidence = journal.seal_sha256
            span = terminal = None
            if facts.entry == "no" or gap:
                # Setup-only reduction; without the derivative evidence nothing is verified.
                recs = reduce_attempt(att, facts, {}, {scope(): "NA" if facts.entry == "no" and not gap
                                                       else "unknown"})
                disposition = progression.overall(att, recs, facts)
            else:
                from . import review
                try:
                    replayed, endpoints = replay(reservation, att, audit, journal)
                    _, disposition, span, terminal, evidence = review.assess(
                        reservation.context.directory, self.root, att, facts, evidence, authorization_sha256,
                        replayed, endpoints, epoch=d.B)
                except records.BAD as exc:
                    gap = True
                    deviations.append("review_gap")
                    evidence = digest(encode([evidence, type(exc).__name__, str(exc)[:256]]))
                    disposition = progression.overall(att, reduce_attempt(att, facts, {}, {scope(): "unknown"}), facts)
                    disposition = replace(disposition, permitted=False, next_action="hold")
            out = progression.result(reservation.permission, att, disposition, audit, end, evidence,
                                     t0=d.t0, duration=d.duration, finished_us=clock(),
                                     deviations=tuple(deviations), protocol_terminal=terminal, span=span)
            cap = self.caps.media if out.disposition.entry != "no" else self.caps.setup
            used = size(reservation.context.directory)
            if self.common_used()+COMMON_TAIL > self.caps.common:
                out = replace(out, safe=False, deviations=(*out.deviations, "common_cap"))
            if used > cap or gap or audit.hold:
                # Fail closed: an attempt over its cap or without its evidence stops the series.
                out = replace(out, safe=False, deviations=(*out.deviations, *(("storage_cap",) if used > cap else ())))
            return out
        return self.cursor.step(permission, callback, spend=spend)
