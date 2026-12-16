"""I2_SPEC_v3 §7.2 single progression order, rows 1-13. An append-only ledger.

Each live row needs its own consumed authorization, the immediately preceding
row's recorded permission, no veto and no unresolved safety or treatment
issue. Nothing here starts a row; it records and decides the next action.

The ledger lives in the canonical W1 series root and names that series. Every
record is checked again on every replay against the action the preceding
records permitted, so a retained ledger cannot carry a start, review or
handoff that the live checks would have refused (LD F19). A media start is
only ever pending at settlement: W5's replay of its sealed evidence and an
independent review, recorded with their own `readiness_review` authorization,
decide pass, carry, pending or hold (LD F1, F2).
"""
from dataclasses import asdict, dataclass
import os
from pathlib import Path
import select
import signal
import sys

from i1.common import RUN, decode, digest, encode, integer, now, require
from i1 import guard as inherited
from i1.launch import exclusive, immutable, load
from i2 import cursor, order, schema as c
from i2.link import protocol as w6_protocol, suite as w6
from i2.validity import EntryFacts
from . import authority, freeze, history, retention

S = c.Slot
VERSION = "mv.i2.readiness.3"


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
CONNECTIONS = 8                        # four connection slots per lifecycle start, partial or not
SLOT_CONNECTIONS = 4
STATUS = ("pass", "pending", "fail", "retry", "exhausted", "hold")
REVIEW_ITEMS = ["w5_replay", "review"]   # what an intact entered start awaits
ADOPTION = "adoption"                    # readiness_review target of the student approval and freeze
HEX = authority.HEX
# RECORD 6 decision 3: rows 9-12 record each media role's actual native bytes
# against its media share; a role above half of it keeps the comparison from
# starting until a later recorded student decision (target STORAGE).
STORAGE_ROWS = (9, 10, 11, 12)
STORAGE = "storage"


def check_rows():
    require([r.number for r in ROWS] == list(range(1, 14)), "row order")
    media = [r for r in ROWS if r.kind == "media"]
    require(tuple(r.slot for r in media) == order.MEDIA_READINESS, "media rows")
    require(R[3].profile == R[4].profile == c.Profile.AMPLE and R[5].profile == R[6].profile == c.Profile.STEP
            and (R[3].arm, R[4].arm, R[5].arm, R[6].arm) == (c.Arm.FULL, c.Arm.SUB)*2, "concurrent rows")
    return ROWS


def planned_lifecycle_us():
    """Planned outer wall of one lifecycle start: the guard margin before B, the
    20 s lead and the lifecycle hard reap (I2 §7.1 offsets, no allowance)."""
    from . import live
    from .timeline import deadlines
    d = deadlines(ROWS[3].slot, 1)
    return live.MARGIN_US + d.reap - d.B


def series_of(root):
    """The canonical W1 series recorded in this root (LD F21)."""
    root = Path(root)
    with (root/"history").open("rb") as f:
        series = cursor.Series.loads(f.readline())
    require(series.root == str(root), "series identity")
    return series


def _hex(x):
    return type(x) is str and HEX.fullmatch(x) is not None


class Ledger:
    """The replayed ledger. Every record is checked against what its prefix
    permitted; anything else refuses the whole replay."""
    def __init__(self):
        self.begins, self.results, self.reviews, self.handoffs = {}, {}, {}, {}
        self.carried, self.failures, self.deviations, self.refusals = [], [], [], []
        self.open = None
        self.open_suite = None     # (row, start) only after history reconciles the exclusive mkdir
        self.runs = set()
        self.inputs = self.adopted = None
        self.storage = []          # later student storage decisions (RECORD 6 decision 3)

    def begin_of(self, row, start):
        return next(b for b in self.begins[row] if b["start"] == start)

    def apply(self, r, vetoed=False):
        kind = r.get("kind")
        if kind in ("review", "begin", "handoff", STORAGE):
            if self.inputs is None:
                require(kind == "review" and _hex(r.get("inputs")), "candidate inventory")
                self.inputs = r["inputs"]
            if kind != "begin":
                require(r["inputs"] == (self.adopted or self.inputs), "series inputs")
        if kind == "begin":
            require(self.next() == ("start", r["row"], r["start"]), "out of order")
            check_begin(self, r)
            self.open = (r["row"], r["start"])
            self.begins.setdefault(r["row"], []).append(r)
            self.runs.add(r["run"])
        elif kind == "result":
            require(self.open == (r["row"], r["start"]), "foreign result")
            begun = self.begin_of(r["row"], r["start"])
            validate(ROWS[r["row"]-1], r, begun)
            self.open = None
            self.open_suite = None
            self.results.setdefault(r["row"], []).append(r)
            if r["status"] in ("fail", "hold", "exhausted"):
                self.failures.append((r["row"], r["start"], r["status"]))
            if r.get("overrun"):
                self.deviations.append((r["row"], r["start"], "suite_wall"))
            if r.get("export"):
                self.deviations.append((r["row"], r["start"], "export_gap"))
        elif kind == "review":
            require(self.next() in (("review", r["row"]), ("wait", r["row"])), "review order")
            check_review(self, r)
            self.reviews.setdefault(r["row"], []).append(r)
            if r["status"] == "fail":
                self.failures.append((r["row"], r["start"], "fail"))
            # Row 12 finishes collection with its pending items; row 13 waits on them.
            outstanding = r["pending"] if r["row"] == 12 and r["status"] == "pending" else r["carried"]
            self.carried.extend(x for x in outstanding if x not in self.carried)
        elif kind == "handoff":
            require(self.next() == ("handoff", r["row"]) and ROWS[r["row"]-1].slot.profile == r["profile"]
                    and _hex(r["review"]) and _hex(r["document"]) and _hex(r["authorization"]), "handoff order")
            self.handoffs[r["row"]] = r
        elif kind == "refused":
            require(self.next() == ("start", r["row"], r["start"]) and type(r["reason"]) is str and r["reason"], "refusal record")
            self.refusals.append((r["row"], r["start"], r["reason"]))
        elif kind == "adopt":
            require(self.next()[0] == "submit" and _hex(r["inputs"]) and _hex(r["review"])
                    and _hex(r["authorization"]), "adoption order")
            self.adopted = r["inputs"]
        elif kind == STORAGE:
            # Only after a storage check of every row 9-12 was recorded.
            require(r["snapshot"] == storage_snapshot(self) and _hex(r["decision"]) and _hex(r["review"])
                    and _hex(r["authorization"]) and _hex(r["inputs"])
                    and all(r["at"] >= self.results[n][-1]["at"] for n in STORAGE_ROWS), "storage decision order")
            self.storage.append(r)
        else:
            raise ValueError("ledger record kind")

    def counts(self):
        """Q8 counts an open directory or a reconciled reserved result once.
        Media starts still count on begin. Replay without disk can only see
        closed UDP results and always waits on an open intent."""
        return dict(starts={n: [b["start"] for b in bs if ROWS[n-1].kind != "udp" or
                               self.open_suite == (n, b["start"]) or
                               any(x["start"] == b["start"] and x["reserved"] for x in self.results.get(n, ()))]
                            for n, bs in self.begins.items()},
                    connections=SLOT_CONNECTIONS*sum(len(self.begins.get(n, ())) for n in (3, 4)))

    def state(self, vetoed=False):
        return dict(**self.counts(),
                    carried=list(self.carried), failures=list(self.failures), open=self.open,
                    deviations=list(self.deviations), refusals=list(self.refusals),
                    lifecycle_wall_us=self.lifecycle_wall(), media_us=self.media_us(),
                    adopted=self.adopted, next=self.next(vetoed))

    def lifecycle_wall(self):
        """One continuous wall from lifecycle A's begin through B's settlement (Q11)."""
        if not self.begins.get(3) or not self.results.get(4):
            return None
        return self.results[4][-1]["at"] - self.begins[3][0]["at"]

    def media_us(self):
        """Observed media time of the readiness media starts; None when any entered start is unknown."""
        reviewed = {(n, r["start"]): r["media_us"] for n, rs in self.reviews.items()
                    for r in rs if "media_us" in r}
        times = [reviewed.get((n, r["start"]), r.get("media_us")) for n, rs in self.results.items()
                 if ROWS[n-1].kind == "media" for r in rs]
        return None if None in times else sum(times)

    def next(self, vetoed=False):
        if vetoed:
            return ("halt", "veto")
        if self.open:
            return ("wait", self.open)
        starts = self.counts()["starts"]
        for row in ROWS:
            n = row.number
            if row.kind == "offline":
                done = self.reviews.get(n, [])
                if not done:
                    return ("review", n)
                last = done[-1]
                if last["status"] == "fail":
                    return ("hold", n)
                if n == 13:
                    if last["status"] == "pending" or self.carried:
                        return ("wait", 13)
                    if self.adopted:
                        return ("adopted", self.adopted)
                    return ("submit", "independent review, student approval, formal freeze")
                if last["status"] == "pending":
                    return ("review", n)
                continue
            made = self.results.get(n, [])
            tries = len(starts.get(n, ()))
            last = made[-1] if made else None
            if last is None:
                return ("start", n, 1)
            if row.kind == "udp":
                if last["status"] == "pass":
                    if n not in self.handoffs:
                        return ("handoff", n)
                    continue
                if last["status"] == "pending":
                    return ("pending", n)
                # Only a signed, safe failed suite inside its wall earns the one identical retry.
                if (last["status"] == "fail" and tries < row.starts and last["signed"]
                        and last["safe"] and not last["overrun"]):
                    return ("start", n, tries+1)
                return ("hold", n)
            if last["status"] == "retry":
                return ("start", n, tries+1) if tries < row.starts else ("hold", n)
            if last["status"] != "pending":
                return ("hold", n)
            reviewed = [v for v in self.reviews.get(n, []) if v["start"] == last["start"]]
            if not reviewed:
                return ("review", n)
            verdict = reviewed[-1]
            if verdict["status"] == "pass":
                if n in (3, 4):
                    first = sum(r["elapsed_us"] for r in self.results.get(3, ()))
                    active = first + sum(r["elapsed_us"] for r in self.results.get(4, ()))
                    wall = self.lifecycle_wall()
                    if (n == 3 and first > LIFECYCLE_WALL_US) or (n == 4 and (
                            active > LIFECYCLE_WALL_US or wall is None or not 0 <= wall <= LIFECYCLE_WALL_US)):
                        return ("hold", n)
                continue
            if verdict["status"] == "pending" and n == 6 and verdict["carried"]:
                continue     # carried pressure exercise or diagnostic item, never adoption
            if verdict["status"] == "pending" and n == 12 and verdict["pending"]:
                continue     # finish collection, then 13 waits on the pending item
            if verdict["status"] == "pending":
                return ("pending", n)
            return ("hold", n)
        raise AssertionError("unreachable")


def check_begin(ledger, r):
    """A start names a fresh run, its own authorization and the reviewed inputs;
    a retry keeps the first start's inputs (LD F9); lifecycle B begins only
    with its planned wall still inside the 120 s lifecycle budget (LD F3)."""
    row = ROWS[r["row"]-1]
    require(row.kind in ("media", "udp") and type(r["run"]) is str and RUN.fullmatch(r["run"])
            and r["run"] not in ledger.runs and _hex(r["authorization"]) and _hex(r["review"])
            and _hex(r["inputs"]) and type(r["at"]) is int and r["at"] >= 0, "begin record")
    if r["start"] > 1:
        require(r["inputs"] == ledger.begin_of(r["row"], 1)["inputs"], "retry inputs")
    require(r["inputs"] == ledger.inputs, "series inputs")
    if r["row"] == 4:
        lifecycle = ledger.begins.get(3)
        require(bool(lifecycle), "lifecycle order")
        a = lifecycle[0]
        require(r["at"] >= a["at"] and r["at"]-a["at"]+planned_lifecycle_us() <= LIFECYCLE_WALL_US,
                "lifecycle wall")


def check_review(ledger, r):
    row = ROWS[r["row"]-1]
    require(r["status"] in ("pass", "pending", "fail") and _hex(r["evidence_sha256"]) and _hex(r["review"])
            and _hex(r["authorization"]) and all(type(x) is str and x for x in (*r["pending"], *r["carried"])),
            "review record")
    if row.kind == "offline":
        require(r["start"] == 0 and not r["carried"], "offline review")
        # A pass has nothing outstanding; a pending review names what is (LD F2).
        require((r["status"] == "pending") == bool(r["pending"]), "offline review status")
        require(r["row"] != 13 or r["status"] != "pass" or not ledger.carried, "carried item at review")
        return
    require(row.kind == "media", "review row")
    last = ledger.results[r["row"]][-1]
    require(r["start"] == last["start"] and r["run"] == last["run"] and last["status"] == "pending"
            and last["entry"] == "yes" and r["evidence_sha256"] == last["evidence_sha256"]
            and _hex(r["disposition"]), "review binding")
    if r["status"] == "pass":
        ok = (r["permitted"] is True and r["next_action"] == "review" and r["verdict"] in ("CLEAN", "OUTCOME")
              and not r["pending"] and not r["carried"])
    elif r["carried"]:
        ok = (r["row"] == 6 and r["status"] == "pending" and r["permitted"] is True
              and r["next_action"] == "carry_pressure_pending" and r["carried"] == r["pending"])
    elif r["status"] == "pending":
        ok = bool(r["pending"]) and r["verdict"] in ("CLEAN", "OUTCOME")
    else:
        ok = not r["pending"]
    require(ok, "review status")


def media_roles(slot):
    """The media roles of a slot: those with a native journal and a `.reserved`."""
    from .supervisor import MEDIA
    from i2 import plan
    return sorted(r for r in plan.topology(slot) if r in MEDIA)


def native_usage(directory):
    """RECORD 6 decision 3 from the attempt files: for every media role with a
    `<role>.reserved`, its media share and the bytes its native journal
    directory holds (each file at the larger of its logical and allocated
    size); `over` when any role holds more than half of its share."""
    roles = {}
    for path in sorted(Path(directory).glob("*.reserved")):
        doc = load(path)
        from .ledger import native_inventory
        require(path.name == doc["role"]+".reserved", "native role")
        held = native_inventory(Path(directory), doc["role"])["held"]
        media = integer(doc["media_B"], 1)
        roles[doc["role"]] = dict(media_B=media, native_B=held, over=2*held > media)
    return dict(roles=roles, over=any(x["over"] for x in roles.values()))


def setup_usage(reservations, end):
    """RECORD 8 observation only. A missing scan is unknown, distinct from
    a measured empty directory. Reservations are the pre-spawn documents."""
    from i2.capture.safety import PERIOD
    observed = end.get("setup") if isinstance(end, dict) else None
    observed = observed if isinstance(observed, dict) else {}
    peaks = observed.get("peak_B")
    peaks = peaks if isinstance(peaks, dict) else {}
    roles = {role: dict(budget_B=doc.get("budget_B"), native_peak_B=peaks.get(role))
             for role, doc in reservations.items()}
    return dict(roles=roles, source="guard.end/setup", period_us=PERIOD,
                samples=observed.get("samples"), before_us=observed.get("before_us"),
                limits="Peak of per-role file sums at max(logical, allocated) bytes, not encoded bytes. "
                       "Scans completed before publish_from only. Between-scan writes, the gap to extension "
                       "and unplanned withheld teardown may be missed.")


def check_storage(row, doc):
    """Rows 9-12: an entered start carries its native storage record unless it holds; other rows carry none."""
    record = doc.get("storage")
    if row.number not in STORAGE_ROWS:
        require(record is None, "storage record")
        return
    if record is None:
        require(doc["entry"] != "yes" or doc["status"] == "hold", "storage record")
        return
    # Ignore the optional observation entirely, including on replay of an older ledger.
    require(type(record) is dict and sorted(record.keys() - {"setup"}) == ["over", "roles"]
            and type(record["roles"]) is dict
            and sorted(record["roles"]) == media_roles(row.slot) and all(
                type(x) is dict and sorted(x) == ["media_B", "native_B", "over"] and type(x["media_B"]) is int
                and x["media_B"] > 0 and type(x["native_B"]) is int and x["native_B"] >= 0
                and x["over"] is (2*x["native_B"] > x["media_B"]) for x in record["roles"].values())
            and record["over"] is any(x["over"] for x in record["roles"].values()), "storage record")


def storage_snapshot(ledger):
    final = []
    for n in STORAGE_ROWS:
        records = ledger.results.get(n)
        require(records and records[-1]["entry"] == "yes" and records[-1].get("storage")
                and records[-1]["status"] == "pending", "storage decision order")
        row = records[-1]
        final.append(dict(row=n, run=row["run"], start=row["start"], evidence=row["evidence_sha256"],
                          usage=digest(encode(row["storage"])),
                          affected=sorted(k for k, v in row["storage"]["roles"].items() if v["over"])))
    return final


def storage_open(ledger):
    """What keeps the comparison from starting under RECORD 6 decision 3: a row
    9-12 without an entered start, an entered start without its storage
    record, or a role above half of its media share, unless a later student
    storage decision is recorded."""
    if ledger.storage:
        try:
            if ledger.storage[-1]["snapshot"] == storage_snapshot(ledger):
                return []
        except (KeyError, ValueError):
            return ["stale storage decision"]
    reasons = []
    for n in STORAGE_ROWS:
        entered = [r for r in ledger.results.get(n, ()) if r["entry"] == "yes"]
        if not entered or any(r.get("storage") is None for r in entered):
            reasons.append(f"row {n} storage unchecked")
        elif any(r["storage"]["over"] for r in entered):
            reasons.append(f"row {n} native bytes above half of the media share")
    return reasons


def validate(row, doc, begun):
    require(doc["status"] in STATUS and doc["entry"] in ("yes", "no", "unknown"), "result status")
    require(doc["run"] == begun["run"], "result names another start")
    integer(doc["elapsed_us"])
    integer(doc["at"])
    require(doc["at"] >= begun["at"], "result clock")
    require(type(doc["pending"]) is list and type(doc["carried"]) is list and not doc["carried"]
            and all(type(x) is str and x for x in doc["pending"]), "pending items")
    require(_hex(doc["evidence_sha256"]), "evidence digest")
    if row.kind == "udp":
        # Keep the I1-LITE band and third-suite exception entirely out of I2.
        require(doc.get("banded") is False and doc["stages"] == list(STAGES)[:len(doc["stages"])]
                and type(doc["reserved"]) is bool and type(doc["overrun"]) is bool and type(doc["safe"]) is bool
                and (doc["signed"] is None or _hex(doc["signed"]))
                and (doc["reserved"] or doc["signed"] is None)
                and doc["entry"] == ("yes" if doc["reserved"] else "no")
                and doc["overrun"] == (doc["elapsed_us"] > row.wall_us), "suite record")
        # A pass is a signed, safe, complete suite inside its wall (LD F8); a
        # pending exercise is no pass and grants no retry (W6, Q8).
        require(doc["status"] in ("pass", "fail", "pending") and
                (doc["status"] != "pass" or (doc["signed"] and doc["safe"] and not doc["overrun"]
                                             and doc["stages"] == list(STAGES) and not doc["pending"])) and
                (doc["status"] != "pending" or (doc["pending"] and doc["signed"] and not doc["overrun"])),
                "suite status")
        return
    require(row.kind == "media", "result row")
    check_storage(row, doc)
    facts = doc["facts"]
    require(facts is None or (type(facts) is dict and EntryFacts(**facts).entry == doc["entry"]), "entry facts")
    require(doc["media_us"] is None or type(doc["media_us"]) is int and doc["media_us"] >= 0, "media time")
    if doc["status"] in ("retry", "exhausted"):
        # An ordinary setup failure only, proved from the audit (LD F2).
        proved = facts is not None and EntryFacts(**facts).retry_evidence
        require(doc["entry"] == "no" and row.starts == 3 and proved and doc["media_us"] == 0
                and (doc["status"] == "exhausted") == (doc["start"] == 3), "setup retry scope")
    elif doc["status"] == "pending":
        # An intact entered start awaits exactly W5's replay and the review.
        require(doc["entry"] == "yes" and doc["pending"] == REVIEW_ITEMS and facts is not None
                and not doc.get("export"), "pending items")
    else:
        require(doc["status"] == "hold" and not doc["pending"], "media status")


def replay(rows, vetoed):
    ledger = Ledger()
    for r in rows:
        ledger.apply(r)
    return ledger


def decide(rows, vetoed):
    """Pure replay of the ledger. Returns the only permitted next action."""
    return replay(rows, vetoed).state(vetoed)


class Ladder:
    """Readiness rows under one exclusive ledger lock in the W1 series root."""
    def __init__(self, root, series_id):
        self.root = Path(root)
        require(self.root.is_absolute() and self.root.resolve() == self.root, "canonical root")
        series = series_of(self.root)
        require(series.stable_id == series_id, "series identity")
        self.series_id = series_id
        self.path = self.root/"readiness"
        check_rows()

    def initialize(self):
        self.path.mkdir(mode=0o700)
        with (self.path/"ledger").open("xb") as f:
            f.write(encode(dict(version=VERSION, series=self.series_id)))
            f.flush()
            os.fsync(f.fileno())
        cursor.initialize_heads(self.path/"ledger")

    def records(self):
        with (self.path/"ledger").open("rb") as f:
            head = decode(f.readline())
            require(head == dict(version=VERSION, series=self.series_id), "ledger identity")
            return [decode(line) for line in f]

    def _append(self, doc):
        from . import series
        raw = encode(doc)
        require(series.common_used(self.root)+len(raw)+8192 <= series.CAPS.common, "common ledger cap")
        cursor.append_pair(self.path/"ledger", raw)
        require(series.common_used(self.root) <= series.CAPS.common, "common retained cap")

    def ledger(self, rows=None):
        path = self.path/"ledger"
        rows = self.records() if rows is None else rows
        lines = [encode(dict(version=VERSION, series=self.series_id)), *map(encode, rows)]
        require(not path.is_symlink() and path.read_bytes() == b"".join(lines), "history divergence")
        cursor.check_heads(path, lines)
        state = replay(rows, False)
        from . import series
        require(series.common_used(self.root) <= series.CAPS.common, "common retained cap")
        history.ladder(self, rows, state)
        return state

    def state(self, rows=None):
        vetoed = bool(authority.vetoes(self.root))
        return self.ledger(rows).state(vetoed)

    def _add(self, ledger, doc):
        ledger.apply(doc)
        self._append(doc)

    def begin(self, row, start, authorization_sha256, inputs_sha256, run, clock=now):
        """Spend the action authorization and record the start before anything runs."""
        with exclusive(self.path/"ledger.lock", True):
            ledger = self.ledger()
            require(ledger.next(bool(authority.vetoes(self.root))) == ("start", row, start),
                    "out of order "+repr(ledger.next()))
            spec = ROWS[row-1]
            action = "udp_suite" if spec.kind == "udp" else "readiness_row"
            doc = dict(kind="begin", row=row, start=start, run=run, authorization=authorization_sha256,
                       review="0"*64, inputs=inputs_sha256, at=clock())
            check_begin(ledger, doc)                    # refuses before the spend
            freeze.candidate(self.root, inputs_sha256)
            from . import series
            require(series.common_used(self.root)+series.COMMON_TAIL <= series.CAPS.common, "common reservation")

            def record(grant, at):
                doc.update(review=grant.review_sha256, at=at)
                self._add(ledger, doc)

            authority.consume(self.root, authorization_sha256, action=action, target=f"row-{row}", clock=clock,
                              attempt=start, series_id=self.series_id, inputs_sha256=inputs_sha256, intent=record)
            return doc

    def refused(self, row, start, reason, clock=now):
        """Record a pre-spend refusal of the permitted start. Nothing is spent."""
        with exclusive(self.path/"ledger.lock", True):
            ledger = self.ledger()
            require(ledger.next() == ("start", row, start), "out of order")
            doc = dict(kind="refused", row=row, start=start, reason=str(reason)[:256] or "refused", at=clock())
            self._add(ledger, doc)
            return doc

    def settle(self, row, start, outcome, clock=now, *, g=None):
        """outcome: status, entry, elapsed_us, pending, carried, evidence_sha256, run and the row detail."""
        with exclusive(self.path/"ledger.lock", True):
            ledger = self.ledger()
            require(ledger.open == (row, start), "no open start")
            retained = {}
            if ROWS[row-1].kind == "media":
                path = self.path/f"row-{row}"/outcome["run"]
                for name in ("w8.entry.seal", "w4.settled", "guard.end", "archive.json"):
                    if (path/name).is_file():
                        retained[name] = digest((path/name).read_bytes())
            else:
                # Bind the result to the same on-disk spend used by state and
                # admission, even if reserve raised before returning to us.
                reservations = ledger.open_suite
                reserved = bool(reservations)
                stages = [s for s in STAGES if (g.path/(s+".intent")).is_file()] if reserved else []
                outcome = dict(outcome, entry="yes" if reserved else "no", reserved=reserved, stages=stages)
            self._add(ledger, dict(kind="result", row=row, start=start, retained=retained, **outcome, at=clock()))
            return ledger.state(bool(authority.vetoes(self.root)))

    def _review_spend(self, row, attempt, authorization_sha256, inputs_sha256, target=None):
        ledger = self.ledger()
        if target == ADOPTION or ledger.adopted:
            require(ledger.adopted in (None, inputs_sha256), "adopted inputs")
            freeze.same_execution(self.root, ledger.inputs, inputs_sha256)
        else:
            require(ledger.inputs in (None, inputs_sha256), "series inputs")
            freeze.candidate(self.root, inputs_sha256)
        from . import series
        require(series.common_used(self.root)+series.COMMON_TAIL <= series.CAPS.common, "common reservation")
        return authority.consume(self.root, authorization_sha256, action="readiness_review",
                                 target=target or f"row-{row}", attempt=attempt, series_id=self.series_id,
                                 inputs_sha256=inputs_sha256)

    def review(self, row, authorization_sha256, inputs_sha256, evidence_sha256, status, pending=(), clock=now):
        """Offline rows 1, 2 and 13 record reviewed evidence under their own
        `readiness_review` authorization. Row 13 only after the ladder says so."""
        with exclusive(self.path/"ledger.lock", True):
            ledger = self.ledger()
            require(ROWS[row-1].kind == "offline" and ledger.next(bool(authority.vetoes(self.root)))
                    in (("review", row), ("wait", row)), "offline order")
            doc = dict(kind="review", inputs=inputs_sha256, row=row, start=0, status=status, evidence_sha256=evidence_sha256,
                       pending=sorted(pending), carried=[], review="0"*64, authorization=authorization_sha256,
                       at=clock())
            check_review(ledger, dict(doc, review="0"*64))
            a = self._review_spend(row, len(ledger.reviews.get(row, ()))+1, authorization_sha256, inputs_sha256)
            doc["review"] = a.review_sha256
            self._add(ledger, doc)
            return ledger.state()

    def assess(self, row, authorization_sha256, inputs_sha256, replayed, endpoints, clock=now, **options):
        """A media row's review (LD F1): W5 replays the start's sealed evidence
        with the entry facts recorded at settlement; W8 binds the single
        disposition; the independent review is its own authorization. Pass,
        carry (row 6 only), pending or hold follow from that disposition."""
        from . import progression
        spec = ROWS[row-1]
        with exclusive(self.path/"ledger.lock", True):
            ledger = self.ledger()
            require(spec.kind == "media" and ledger.next(bool(authority.vetoes(self.root))) == ("review", row),
                    "review order")
            last = ledger.results[row][-1]
            begun = ledger.begin_of(row, last["start"])
            require(inputs_sha256 == begun["inputs"], "review inputs")
            grant = authority.verify(self.root, authorization_sha256, action="readiness_review",
                target=f"row-{row}", attempt=last["start"], series_id=self.series_id, inputs_sha256=inputs_sha256)
            require(all(r.get("review") != grant.review_sha256 for r in self.records()), "review reused")
            freeze.candidate(self.root, inputs_sha256)
            facts = EntryFacts(**last["facts"])
            from . import review
            attempt = replayed.attempt if isinstance(replayed, review.Sources) else replayed.trace.attempt
            require(attempt.slot == spec.slot and attempt.number == last["start"] and attempt.run == last["run"],
                    "replayed attempt")
            require(not options, "review options must be evidenced")
            path = self.path/f"row-{row}"/last["run"]
            recommendations, d, span, terminal, report = review.assess(path, self.root, attempt, facts,
                last["evidence_sha256"], begun["authorization"], replayed, endpoints)
            w5 = {x.next_action for x in recommendations.values()}
            missing = sorted(set(d.required_exercises)-set(d.completed_exercises))
            if d.permitted and d.next_action == "review":
                status, pending, carried = "pass", [], []
            elif d.permitted and d.next_action == "carry_pressure_pending" and missing:
                status, pending, carried = "pending", missing, missing
            elif (w5 == {"hold"} and missing and d.verdict in ("CLEAN", "OUTCOME") and d.treatment == "verified"
                  and facts.entry == "yes" and facts.reaped and not facts.veto and not facts.possible_release):
                status, pending, carried = "pending", missing, []
            else:
                status, pending, carried = "fail", [], []
            doc = dict(kind="review", inputs=inputs_sha256, row=row, start=last["start"], run=last["run"], status=status,
                       evidence_sha256=last["evidence_sha256"], pending=pending, carried=carried,
                       review="0"*64, authorization=authorization_sha256, disposition=digest(d.dumps()),
                       report=report, media_us=span.elapsed_us, manifest=attempt.manifest_sha256,
                       verdict=d.verdict, next_action=d.next_action, permitted=d.permitted, at=clock())
            check_review(ledger, doc)
            a = self._review_spend(row, last["start"], authorization_sha256, inputs_sha256)
            doc["review"] = a.review_sha256
            self._add(ledger, doc)
            return ledger.state()

    def suite(self, row, start, authorization_sha256, inputs_sha256, run, *, protocol, capture, safe,
              ports=UDP_PORTS, clock=now, platform=w6_protocol.preflight):
        """Rows 5, 7 and 8: one W6 suite. The unbound platform check runs before
        the spend (Q8, LD F7); then spend, W6 reserve, conduct with every stage
        capture in a bounded child killed at the work deadline (LD F22), and
        settle. The settle guard fields are this process's own checks at
        settle time, never constants. Any failure after the spend is recorded
        with what was reserved and which stages started, never left open."""
        spec = ROWS[row-1]
        require(spec.kind == "udp" and callable(capture) and callable(safe), "suite row")
        began = clock()
        actual = platform()
        require(encode(actual) == encode([w6_protocol.REQUEST, w6_protocol.READBACK]), "unbound buffer")
        previous = None
        if start == 2:
            first = [r for r in self.records() if r["kind"] == "result" and r["row"] == row]
            require(len(first) == 1 and first[0]["status"] == "fail" and first[0].get("signed"), "retry history")
            previous = first[0]["signed"]
        self.begin(row, start, authorization_sha256, inputs_sha256, run, clock)
        udp = self.root/"udp"
        udp.mkdir(mode=0o700, exist_ok=True)
        g = w6.Grant(udp, c.Attempt(spec.slot, start, run, inputs_sha256), protocol, authorization_sha256,
                     previous, began)
        supplied_safe = safe

        def safe():
            try:
                retention.check(g.path, suite=True)
                return supplied_safe() and not authority.vetoes(self.root)
            except (ValueError, OSError):
                return False

        signed = failure = None
        status, pending, safe_flag = "fail", [], False
        before = set(inherited.children())
        subreaper(True)
        try:
            w6.reserve(g, clock=clock, platform=lambda: actual)
            exit_ = 0
            try:
                w6.conduct(g, bounded(capture, clock, safe), safe, clock=clock)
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
            safe_flag = outcome["safe"] is True
            pending = [] if status != "pending" else [s for s in STAGES if outcome["grades"][s]["status"] != "passed"]
        except Exception as exc:
            status, failure = "fail", failure or f"{type(exc).__name__}: {exc}"[:256]
        finally:
            leftovers(before)
            subreaper(False)
        if not safe():
            status, pending, safe_flag = "fail", [], False
        elapsed = max(0, clock()-began)
        overrun = elapsed > spec.wall_us
        if overrun:
            status, pending = "fail", []
        evidence = signed or digest(encode(dict(blocked=failure, run=run)))
        return self.settle(row, start, dict(status=status, elapsed_us=elapsed,
                                            pending=pending, carried=[], evidence_sha256=evidence, run=run,
                                            banded=False, signed=signed, safe=safe_flag,
                                            overrun=overrun, failure=failure), clock, g=g)

    def handoff(self, row, authorization_sha256, inputs_sha256, *, protocol, clock=now):
        """After independent review of the passed suite, under its own
        `readiness_review` authorization: W6 handoff, stored once per profile
        for the matching media rows and journaled in the ledger. The next row
        cannot start without it (LD F8)."""
        spec = ROWS[row-1]
        with exclusive(self.path/"ledger.lock", True):
            ledger = self.ledger()
            require(spec.kind == "udp" and ledger.next(bool(authority.vetoes(self.root))) == ("handoff", row),
                    "passed suite")
            last = ledger.results[row][-1]
            begun = ledger.begin_of(row, last["start"])
            first = ledger.results[row][0]
            g = w6.Grant(self.root/"udp", c.Attempt(spec.slot, last["start"], begun["run"], begun["inputs"]),
                         protocol, begun["authorization"], None if last["start"] == 1 else first["signed"],
                         load(self.root/"udp"/spec.slot.profile/str(last["start"])/"reserved")["binding"]["start"])
            a = self._review_spend(row, last["start"], authorization_sha256, inputs_sha256)
            doc = w6.handoff(g, last["signed"], a.review_sha256)
            sha = immutable(self.path/f"handoff-{spec.slot.profile}.json", doc)
            self._add(ledger, dict(kind="handoff", inputs=inputs_sha256, row=row, profile=str(spec.slot.profile), review=a.review_sha256,
                                   authorization=authorization_sha256, document=sha, at=clock()))
            return encode(doc)

    def handoff_document(self, profile):
        """The journaled handoff bytes for a media row of this profile, or refuse."""
        rows = [r for r in self.ledger().handoffs.values() if r["profile"] == str(profile)]
        require(len(rows) == 1, "qualified handoff for "+str(profile))
        raw = (self.path/f"handoff-{profile}.json").read_bytes()
        require(digest(raw) == rows[0]["document"], "handoff document")
        return raw

    def adopt(self, authorization_sha256, inputs_sha256, clock=now):
        """After the submitted readiness passed independent review, student
        approval and the formal freeze: one `readiness_review` authorization for
        target `adoption` naming the frozen inventory digest. Comparison steps
        require this record (LD F4)."""
        with exclusive(self.path/"ledger.lock", True):
            ledger = self.ledger()
            require(ledger.next(bool(authority.vetoes(self.root)))[0] == "submit", "adoption order")
            frozen_inventory(self.root, inputs_sha256)
            a = self._review_spend(0, 1, authorization_sha256, inputs_sha256, target=ADOPTION)
            self._add(ledger, dict(kind="adopt", inputs=inputs_sha256, review=a.review_sha256,
                                   authorization=authorization_sha256, at=clock()))
            return ledger.state()


    def storage_decision(self, authorization_sha256, inputs_sha256, decision_sha256, clock=now):
        """RECORD 6 decision 3: a later student decision on the rows 9-12
        storage check, under its own `readiness_review` authorization for
        target `storage`, naming the digest of the recorded decision."""
        with exclusive(self.path/"ledger.lock", True):
            ledger = self.ledger()
            n = len(ledger.storage)+1
            doc = dict(kind=STORAGE, decision=decision_sha256, review="0"*64, authorization=authorization_sha256,
                       snapshot=storage_snapshot(ledger), inputs=inputs_sha256,
                       at=clock())
            ledger.apply(dict(doc))
            a = self._review_spend(0, n, authorization_sha256, inputs_sha256, target=STORAGE)
            doc["review"] = a.review_sha256
            self._append(doc)
            return ledger.state()


FREEZE = Path("freeze")/"inventory.json"


def frozen_inventory(root, inputs_sha256):
    """The formal freeze inventory of this series root whose digest is the
    reviewed inputs: a regular file, not a link, or refuse."""
    path = Path(root)/FREEZE
    require(path.is_file() and not path.is_symlink(), "final freeze inventory absent")
    raw = path.read_bytes()
    require(digest(raw) == inputs_sha256, "freeze inventory does not match the inputs")
    freeze.revalidate(path, inputs_sha256)
    return raw


def storage_check(root, series_id):
    """Refuse while the rows 9-12 storage check is open (RECORD 6 decision 3)."""
    reasons = storage_open(Ladder(root, series_id).ledger())
    require(not reasons, "storage check open: "+"; ".join(reasons))


def adopted(root, series_id):
    """The adopted frozen inputs digest, or refuse: comparison requires the
    complete ladder, its independent review and the recorded adoption."""
    ladder = Ladder(root, series_id)
    require((ladder.path/"ledger").is_file(), "readiness ladder")
    state = ladder.state()
    require(state["next"][0] == "adopted", "readiness not adopted")
    frozen_inventory(root, state["adopted"])
    freeze.same_execution(root, ladder.ledger().inputs, state["adopted"])
    return state["adopted"]


def subreaper(on):
    """Adopt orphaned stage descendants while a suite runs, so that no capture
    child can leave the descendant inventory by losing its parent."""
    import ctypes
    require(ctypes.CDLL(None).prctl(36, int(on), 0, 0, 0) == 0, "subreaper")


def leftovers(before):
    """Kill and reap children adopted during the suite after the settle guard saw them."""
    from .supervisor import descendants
    end = now()+1_000_000
    while now() < end:
        children = set(inherited.children())-before
        if not children:
            return
        for pid in children:
            try:
                for child in descendants(pid):
                    try:
                        os.kill(child, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                os.kill(pid, signal.SIGKILL)
                os.waitpid(pid, os.WNOHANG)
            except (ProcessLookupError, ChildProcessError):
                pass
        select.poll().poll(1)
    require(not set(inherited.children())-before, "unreaped suite")


def bounded(capture, clock, safe=lambda: True):
    """Each W6 stage capture runs in a forked child in its own process group,
    killed with its group at the stage's work deadline on the suite clock and
    reaped (LD F22). A stalled stage cannot hold the suite past its wall."""
    def run(stage, path, deadline):
        before = set(inherited.children())
        r, w = os.pipe()
        sys.stdout.flush()
        sys.stderr.flush()
        pid = os.fork()
        if not pid:
            code = 0
            try:
                os.close(r)
                os.setpgid(0, 0)
                capture(stage, path, deadline)
            except BaseException as exc:
                code = 1
                try:
                    os.write(w, f"{type(exc).__name__}: {exc}"[:256].encode())
                except OSError:
                    pass
            os._exit(code)
        os.close(w)
        try:
            os.setpgid(pid, pid)
        except OSError:
            pass
        chunks, killed = [], False
        try:
            poll = select.poll()
            poll.register(r, select.POLLIN | select.POLLHUP)
            while True:
                try:
                    allowed = safe() and clock() < deadline
                except Exception:
                    allowed = False
                if not allowed:
                    killed = True
                    break
                if poll.poll(2):
                    data = os.read(r, 4096)
                    if not data:
                        break
                    chunks.append(data)
        finally:
            os.close(r)
            if killed:
                try:
                    os.killpg(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            _, raw, _ = os.wait4(pid, 0)
            # Include workers reparented away from their original process group.
            if killed:
                leftovers(before)
        if killed:
            raise ValueError("stage deadline")
        if os.waitstatus_to_exitcode(raw) != 0:
            raise ValueError(b"".join(chunks).decode(errors="replace") or "stage worker")
    return run
