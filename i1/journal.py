"""Typed decoded journal boundary for the offline L1 reduction, including fixture events.

The decoder supplies a bound viewer endpoint and canonical logical member (a = tick,
b/e followed by one hex tile). A seal attests continuous receiver and validation
coverage through its timestamp except for explicit holes. Never infer one from EOF.
"""
from bisect import bisect_right
from collections import defaultdict
from dataclasses import dataclass, field
from operator import itemgetter
import re

from i1.common import D, RUN, SCHEMA, g, integer, require, tick_event, u


@dataclass(frozen=True, slots=True)
class Member:
    viewer: int
    index: int
    token: str

    def __post_init__(self):
        integer(self.viewer, 0, 2)
        require(re.fullmatch(r"a|[be][0-9a-f]", self.token), "member")
        integer(self.index, 0, 1259 if self.token == "a" else 419)

    @property
    def pts(self):
        return u(self.index) if self.token == "a" else g(self.index)

    @property
    def event(self):
        return tick_event(self.index) if self.token == "a" else self.index+1


@dataclass(frozen=True, slots=True)
class Frame:
    schema: str
    run: str
    viewer: int
    index: int
    token: str
    pts_us: int
    event: int
    seq: int
    kind: str
    time_us: int
    ref: int | None = None
    end_us: int | None = None
    stage: str | None = None


@dataclass
class Evidence:
    receipts: list = field(default_factory=list)
    holes: list = field(default_factory=list)
    through: int = -1
    observed_first: bool = False
    invalid: list = field(default_factory=list)

    @property
    def duplicates(self):
        return max(0, len(self.receipts)-1)


@dataclass(frozen=True)
class Picture:
    viewer: int
    index: int
    occupied: int
    truth: int
    selected: tuple[str, ...] | None

    def __post_init__(self):
        integer(self.viewer, 0, 2)
        integer(self.index, 0, 419)
        integer(self.occupied, 0, 65535)
        require(integer(self.truth, 0, 65535).bit_count() == 3, "truth mask")
        if self.selected is not None:
            require(len(set(self.selected)) == len(self.selected) and
                    set(self.selected) <= set(self.visuals), "selection outside catalogue")

    @property
    def visuals(self):
        return tuple(f"{layer}{t:x}" for t in range(16) if self.occupied & (1 << t)
                     for layer in "be")

    @property
    def required(self):
        return tuple(f"b{t:x}" for t in range(16) if self.occupied & self.truth & (1 << t))

    @property
    def orphaned(self):
        return tuple(t for t in self.selected or () if t[0] == "e" and "b"+t[1] not in self.selected)

    def member(self, token):
        return Member(self.viewer, 3*self.index if token == "a" else self.index, token)


class Journal:
    def __init__(self, run, t0_us, pictures, ticks):
        require(RUN.fullmatch(run), "run")
        self.run, self.t0 = run, integer(t0_us)
        self.pictures = tuple(pictures)
        self.ticks = tuple(ticks)
        visual = [p.member(token) for p in self.pictures for token in p.visuals]
        require(len({(p.viewer, p.index) for p in self.pictures}) == len(self.pictures)
                and len(set(self.ticks)) == len(self.ticks)
                and all(t.token == "a" for t in self.ticks)
                and {p.member("a") for p in self.pictures} <= set(self.ticks), "ledger")
        self.members = {k: Evidence() for k in (*self.ticks, *visual)}
        self.faults = [("dependency", p.member(token))
                       for p in self.pictures for token in p.orphaned]
        self.audit = []
        self.frames = {}
        self.stages = defaultdict(list)

    def stage_at(self, key, time_us):
        events = self.stages.get(key, ())
        end = bisect_right(events, time_us, key=itemgetter(0))
        return events[end-1] if end else None

    @classmethod
    def from_plan(cls, master, ledger, truth, selections):
        """Functional replay borrows only the 30-picture schedule, never a smoke denominator."""
        short = master.get("slot") == "functional" and master.get("series") == "I1-LITE"
        count = 30 if short else 420
        for obj in (master, ledger, truth):
            require(obj["schema"] == SCHEMA and obj["run"] == master["run"]
                    and obj["kind"] == ("lifecycle" if short else "smoke"), "smoke identity")
        require(len(ledger["pictures"]) == 3*count and len(ledger["ticks"]) == 9*count and
                len(truth["masks"]) == 3 and all(len(m) == count for m in truth["masks"]), "scope")
        pictures, ticks = [], []
        for row in ledger["pictures"]:
            v, i = row["viewer"], row["index"]
            require(row["pts_us"] == g(i) and row["event"] == i+1 and
                    row["schedule_us"] == master["t0_us"]+g(i), "picture schedule")
            pictures.append(Picture(v, i, row["occupied"], truth["masks"][v][i], selections.get((v,i))))
        for row in ledger["ticks"]:
            m = Member(row["viewer"], row["index"], "a")
            require(row["pts_us"] == m.pts and row["event"] == m.event and
                    row["schedule_us"] == master["t0_us"]+m.pts, "tick schedule")
            ticks.append(m)
        obj = cls(master["run"], master["t0_us"], pictures, ticks)
        require({(k.viewer, k.index) for k in obj.ticks} ==
                {(v,j) for v in range(3) for j in range(3*count)}, "tick inventory")
        obj.drain = g(count)+3000000
        return obj

    def read(self, decoded):
        """Ingest decoded records in any journal order. A separate valid event binds the read."""
        require(not self.frames, "already ingested")
        pending, generated = {}, {}
        # All viewers share a generation stamp for the entire picture.
        def source(key):
            return key.token == "a", key.index

        for row in decoded:
            e = Frame(**row)
            require(e.schema == SCHEMA and e.run == self.run, "journal schema or run")
            key = Member(e.viewer, e.index, e.token)
            ident = (e.viewer, integer(e.seq))
            require(ident not in self.frames, "duplicate recorder event")
            self.frames[ident] = e
            require(key in self.members and integer(e.pts_us) == key.pts
                    and integer(e.event) == key.event, "wrong opportunity")
            age = integer(e.time_us) - self.t0 - key.pts
            require(age >= 0, "negative age")
            require((e.kind == "gap") == (e.end_us is not None)
                    and (e.kind == "stage") == (e.stage is not None)
                    and (e.kind in ("valid", "invalid")) == (e.ref is not None), "event fields")
            data = self.members[key]
            if e.kind == "gap":
                data.holes.append((age, integer(e.end_us, e.time_us)-self.t0-key.pts))
            elif e.kind == "seal":
                data.through = max(data.through, age)
            elif e.kind == "ReceiveComplete":
                pending[ident] = key
                if e.time_us > self.t0+getattr(self, "drain", D):
                    self.audit.append(e)
            elif e.kind == "stage":
                require(e.stage in ("generated", "partial", "ingress", "join", "admitted",
                                    "opened", "committed", "handoff", "reset", "terminal"), "stage")
                self.stages[key].append((e.time_us, e.seq, e.stage))
                if e.stage == "generated" and generated.setdefault(source(key), e.time_us) != e.time_us:
                    self.faults.append(("generation_conflict", key))
            else:
                require(e.kind in ("valid", "invalid"), "event kind")
        for events in self.stages.values():
            events.sort()
        for ident, key in pending.items():
            if self.frames[ident].time_us < generated.get(source(key), 0):
                self.faults.append(("receipt_before_generation", key))
        for e in self.frames.values():
            if e.ref is None:
                continue
            ident = (e.viewer, integer(e.ref))
            key = pending.pop(ident, None)
            require(key == Member(e.viewer, e.index, e.token), "orphan attestation")
            read = self.frames[ident]
            require(read.time_us <= e.time_us and read.seq < e.seq, "attestation order")
            age = read.time_us-self.t0-key.pts
            if e.kind == "invalid":
                self.members[key].invalid.append((age, e.ref))
                self.faults.append(("invalid", key))
            else:
                self.members[key].receipts.append((age, e.ref))
        for ident, key in pending.items():
            age = self.frames[ident].time_us-self.t0-key.pts
            self.members[key].holes.append((age, age))
        for key, data in self.members.items():
            data.receipts.sort()
            if data.duplicates:
                self.faults.append(("duplicate", key))
        return self
