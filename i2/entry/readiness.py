"""I2_SPEC_v3 §7.2 single progression order, rows 1-13. An append-only ledger.

Each live row needs its own consumed authorization, the immediately preceding
row's recorded permission, no veto and no unresolved safety or treatment
issue. Nothing here starts a row; it records and decides the next action.
"""
from dataclasses import dataclass
import os
from pathlib import Path

from i1.common import decode, digest, encode, integer, now, require
from i1 import guard as inherited
from i1.launch import exclusive, immutable, load
from i2 import order, schema as c
from i2.link import suite as w6
from . import authority

S = c.Slot


@dataclass(frozen=True)
class Row:
    number: int
    name: str
    kind: str                 # offline, media, udp
    slot: c.Slot | None
    starts: int               # media setup tries, UDP suites, 0 offline
    wall_us: int | None


R = order.MEDIA_READINESS
ROWS = (
    Row(1, "offline_preflight", "offline", None, 0, None),
    Row(2, "offline_production", "offline", None, 0, None),
    Row(3, "lifecycle_A", "media", R[0], 1, None),
    Row(4, "lifecycle_B", "media", R[1], 1, None),
    Row(5, "udp_pressure", "udp", S(c.Fixture.UDP, None, c.Profile.PRESSURE, None, None), 2, 45_000_000),
    Row(6, "pressure", "media", R[2], 3, None),
    Row(7, "udp_ample", "udp", S(c.Fixture.UDP, None, c.Profile.AMPLE, None, None), 2, 45_000_000),
    Row(8, "udp_step", "udp", S(c.Fixture.UDP, None, c.Profile.STEP, None, None), 2, 45_000_000),
    Row(9, "ample_full", "media", R[3], 3, None),
    Row(10, "ample_sub", "media", R[4], 3, None),
    Row(11, "step_full", "media", R[5], 3, None),
    Row(12, "step_sub", "media", R[6], 3, None),
    Row(13, "offline_review", "offline", None, 0, None),
)
STAGES = w6.STAGES
UDP_PORTS = (47810, 47811, 47812)     # W6 Plan ports for the UDP-only stages
LIFECYCLE_WALL_US = 120_000_000
CONNECTIONS = 8
STATUS = ("pass", "pending", "fail", "retry", "exhausted", "hold")


def check_rows():
    require([r.number for r in ROWS] == list(range(1, 14)), "row order")
    media = [r for r in ROWS if r.kind == "media"]
    require(tuple(r.slot for r in media) == order.MEDIA_READINESS, "media rows")
    require(R[3].profile == R[4].profile == c.Profile.AMPLE and R[5].profile == R[6].profile == c.Profile.STEP
            and (R[3].arm, R[4].arm, R[5].arm, R[6].arm) == (c.Arm.FULL, c.Arm.SUB)*2, "concurrent rows")
    return ROWS


class Ladder:
    """Readiness rows under one exclusive ledger lock in the series root."""
    def __init__(self, root, series_id):
        self.root = Path(root)
        require(self.root.is_absolute() and self.root.resolve() == self.root, "canonical root")
        self.series_id = series_id
        self.path = self.root/"readiness"
        check_rows()

    def initialize(self):
        self.path.mkdir(mode=0o700)
        with (self.path/"ledger").open("xb") as f:
            f.write(encode(dict(version="mv.i2.readiness.1", series=self.series_id)))
            os.fsync(f.fileno())

    def records(self):
        with (self.path/"ledger").open("rb") as f:
            head = decode(f.readline())
            require(head == dict(version="mv.i2.readiness.1", series=self.series_id), "ledger identity")
            return [decode(line) for line in f]

    def _append(self, doc):
        with (self.path/"ledger").open("ab") as f:
            f.write(encode(doc))
            f.flush()
            os.fsync(f.fileno())

    def state(self, rows=None):
        return decide(self.records() if rows is None else rows, bool(authority.vetoes(self.root)))

    def begin(self, row, start, authorization_sha256, inputs_sha256, run):
        """Spend the action authorization and record the start before anything runs."""
        with exclusive(self.path/"ledger.lock", True):
            s = self.state()
            require(s["next"] == ("start", row, start), "out of order "+repr(s["next"]))
            spec = ROWS[row-1]
            action = "udp_suite" if spec.kind == "udp" else "readiness_row"
            a = authority.consume(self.root, authorization_sha256, action=action, target=f"row-{row}",
                                  attempt=start, series_id=self.series_id, inputs_sha256=inputs_sha256)
            doc = dict(kind="begin", row=row, start=start, run=run, authorization=authorization_sha256,
                       review=a.review_sha256, inputs=inputs_sha256)
            self._append(doc)
            return doc

    def settle(self, row, start, outcome):
        """outcome: status, entry, elapsed_us, pending, carried, evidence_sha256 and suite detail."""
        with exclusive(self.path/"ledger.lock", True):
            s = self.state()
            require(s["open"] == (row, start), "no open start")
            doc = dict(kind="result", row=row, start=start, **outcome)
            validate(ROWS[row-1], doc)
            self._append(doc)
            return self.state()

    def suite(self, row, start, authorization_sha256, inputs_sha256, run, *, protocol, capture, safe,
              ports=UDP_PORTS, clock=now, platform=None):
        """Rows 5, 7 and 8: one W6 suite. Spend the action authorization, then
        W6 reserve, conduct and settle under this ladder; record the result with
        banded=False and the four I2 stages only. The settle guard fields are
        this process's own checks at settle time, never constants."""
        spec = ROWS[row-1]
        require(spec.kind == "udp" and callable(capture) and callable(safe), "suite row")
        previous = None
        if start == 2:
            first = [r for r in self.records() if r["kind"] == "result" and r["row"] == row]
            require(len(first) == 1 and first[0]["status"] == "fail" and first[0].get("signed"), "retry history")
            previous = first[0]["signed"]
        self.begin(row, start, authorization_sha256, inputs_sha256, run)
        began = clock()
        udp = self.root/"udp"
        udp.mkdir(mode=0o700, exist_ok=True)
        g = w6.Grant(udp, c.Attempt(spec.slot, start, run, inputs_sha256), protocol, authorization_sha256,
                     previous, began)
        signed, failure = None, None
        try:
            w6.reserve(g, clock=clock, **({} if platform is None else dict(platform=platform)))
            exit_ = 0
            try:
                w6.conduct(g, capture, safe, clock=clock)
            except Exception as exc:          # recorded, never retried in place
                exit_, failure = 1, f"{type(exc).__name__}: {exc}"[:256]
            try:
                inherited.ports_free(ports)
                free = True
            except (OSError, ValueError):
                free = False
            from .supervisor import descendants
            guard = dict(action=g.permission, start=g.start, deadline=g.deadline, exit=exit_,
                         reaped=not descendants(os.getpid()), ports_free=free,
                         no_veto=not authority.vetoes(self.root), safe=bool(safe()))
            signed = w6.settle(g, guard, clock=clock)
            outcome, _ = w6.sealed(g.path, signed)
            status = {"passed": "pass", "failed": "fail"}.get(outcome["status"], "pending")
            stages = [s for s in STAGES if outcome["controls"][s+".intent"] is not None]
            pending = [] if status != "pending" else [s for s in STAGES if outcome["grades"][s]["status"] != "passed"]
        except Exception as exc:
            status, stages, pending = "fail", [], []
            failure = failure or f"{type(exc).__name__}: {exc}"[:256]
        evidence = signed or digest(encode(dict(blocked=failure, run=run)))
        return self.settle(row, start, dict(status=status, entry="yes", elapsed_us=max(0, clock()-began),
                                            pending=pending, carried=[], evidence_sha256=evidence,
                                            banded=False, stages=stages, signed=signed, failure=failure))

    def handoff(self, row, review_sha256, *, protocol):
        """After independent review of the passed suite: W6 handoff, stored once
        per profile for the matching media rows, and journaled in the ledger."""
        spec = ROWS[row-1]
        with exclusive(self.path/"ledger.lock", True):
            rows = self.records()
            results = [r for r in rows if r["kind"] == "result" and r["row"] == row]
            require(spec.kind == "udp" and results and results[-1]["status"] == "pass", "passed suite")
            last = results[-1]
            begun = next(r for r in rows if r["kind"] == "begin" and r["row"] == row and r["start"] == last["start"])
            g = w6.Grant(self.root/"udp", c.Attempt(spec.slot, last["start"], begun["run"], begun["inputs"]),
                         protocol, begun["authorization"], None if last["start"] == 1 else
                         next(r for r in results if r["start"] == 1)["signed"],
                         load(self.root/"udp"/spec.slot.profile/str(last["start"])/"reserved")["binding"]["start"])
            doc = w6.handoff(g, last["signed"], review_sha256)
            sha = immutable(self.path/f"handoff-{spec.slot.profile}.json", doc)
            self._append(dict(kind="handoff", row=row, profile=str(spec.slot.profile), review=review_sha256,
                              document=sha))
            return encode(doc)

    def handoff_document(self, profile):
        """The journaled handoff bytes for a media row of this profile, or refuse."""
        rows = [r for r in self.records() if r["kind"] == "handoff" and r["profile"] == str(profile)]
        require(len(rows) == 1, "qualified handoff for "+str(profile))
        raw = (self.path/f"handoff-{profile}.json").read_bytes()
        require(digest(raw) == rows[0]["document"], "handoff document")
        return raw

    def review(self, row, evidence_sha256, status, pending=()):
        """Offline rows 1, 2 and 13 record reviewed evidence. Row 13 only after the ladder says so."""
        with exclusive(self.path/"ledger.lock", True):
            s = self.state()
            require(s["next"] == ("review", row) and status in ("pass", "pending", "fail"), "offline order")
            doc = dict(kind="review", row=row, status=status, evidence_sha256=evidence_sha256,
                       pending=sorted(pending))
            require(len(evidence_sha256) == 64 and int(evidence_sha256, 16) >= 0, "evidence digest")
            self._append(doc)
            return self.state()


def validate(row, doc):
    require(doc["status"] in STATUS and doc["entry"] in ("yes", "no", "unknown"), "result status")
    integer(doc["elapsed_us"])
    require(all(type(x) is str for x in (*doc["pending"], *doc["carried"])), "pending items")
    require(len(doc["evidence_sha256"]) == 64, "evidence digest")
    if row.kind == "udp":
        # Keep the I1-LITE band and third-suite exception entirely out of I2.
        require(doc.get("banded") is False and doc["stages"] == list(STAGES)[:len(doc["stages"])]
                and doc["entry"] == "yes" and doc["elapsed_us"] <= row.wall_us, "suite record")
        # A pending exercise is no pass and grants no retry (W6, Q8).
        require(doc["status"] in ("pass", "fail", "pending") and
                (doc["status"] != "pending" or doc["pending"]), "suite status")
    elif row.kind == "media":
        require(doc["status"] != "retry" or (doc["entry"] == "no" and row.starts == 3), "setup retry scope")
        require(doc["status"] != "pending" or doc["pending"], "pending items")
        require(not doc["carried"] or (row.number == 6 and doc["status"] == "pending"
                                       and set(doc["carried"]) <= set(doc["pending"])), "carry scope")


def decide(rows, vetoed):
    """Pure replay of the ledger. Returns the only permitted next action."""
    starts, results, reviews = {}, {}, {}
    carried, failures, deviations = [], [], []
    open_ = None
    for r in rows:
        if r["kind"] == "begin":
            require(open_ is None, "overlapping starts")
            open_ = (r["row"], r["start"])
            starts.setdefault(r["row"], []).append(r["start"])
        elif r["kind"] == "result":
            require(open_ == (r["row"], r["start"]), "foreign result")
            open_ = None
            results.setdefault(r["row"], []).append(r)
            carried.extend(x for x in r["carried"] if x not in carried)
            if r["status"] in ("fail", "hold", "exhausted"):
                failures.append((r["row"], r["start"], r["status"]))
        elif r["kind"] == "review":
            reviews.setdefault(r["row"], []).append(r)
            if r["status"] == "fail":
                failures.append((r["row"], 0, "fail"))
    state = dict(starts=starts, carried=carried, failures=failures, open=open_, deviations=deviations)
    if vetoed:
        return dict(state, next=("halt", "veto"))
    if open_:
        return dict(state, next=("wait", open_))
    lifecycle = sum(r["elapsed_us"] for n in (3, 4) for r in results.get(n, ()))
    for row in ROWS:
        n = row.number
        if row.kind == "offline":
            done = reviews.get(n, [])
            if n == 13:
                if not done:
                    return dict(state, next=("review", 13))
                last = done[-1]
                if last["status"] == "fail":
                    return dict(state, next=("hold", 13))
                if last["status"] == "pending" or last["pending"] or carried:
                    return dict(state, next=("wait", 13))
                return dict(state, next=("submit", "independent review, student approval, formal freeze"))
            if not done or done[-1]["status"] == "pending":
                return dict(state, next=("review", n))
            if done[-1]["status"] == "fail":
                return dict(state, next=("hold", n))
            continue
        made = results.get(n, [])
        tries = len(starts.get(n, []))
        last = made[-1] if made else None
        if last is None:
            return dict(state, next=("start", n, 1))
        if row.kind == "udp":
            if last["status"] == "pass":
                continue
            if last["status"] == "pending":
                return dict(state, next=("pending", n))
            if tries < 2:
                return dict(state, next=("start", n, tries+1))
            return dict(state, next=("hold", n))
        if last["status"] == "retry" and tries < row.starts:
            return dict(state, next=("start", n, tries+1))
        if last["status"] == "retry":
            return dict(state, next=("hold", n))
        if last["status"] == "pass":
            # Both lifecycle cases together within 120 s wall (four connections per start).
            first = sum(r["elapsed_us"] for r in results.get(3, ()))
            if (n == 3 and first > LIFECYCLE_WALL_US) or (n == 4 and lifecycle > LIFECYCLE_WALL_US):
                return dict(state, next=("hold", n))
            continue
        if last["status"] == "pending" and n == 6 and last["entry"] == "yes" and last["carried"]:
            continue     # carried pressure exercise or diagnostic item, never adoption
        if last["status"] == "pending" and n == 12 and last["entry"] == "yes":
            carried.extend(x for x in last["pending"] if x not in carried)
            continue     # finish collection, then 13 waits on the pending item
        if last["status"] == "pending":
            return dict(state, next=("pending", n))
        return dict(state, next=("hold", n))
    raise AssertionError("unreachable")
