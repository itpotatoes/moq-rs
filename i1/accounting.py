"""Replay unique resources, QUIC credit and writer boundaries without using end labels."""
from collections import Counter, defaultdict
from dataclasses import dataclass, field

from i1.common import integer, require
from i1.schema import LIMITS


def capacity(rows):
    from i1.schema import table
    table(rows)
    totals = [(2*sum(bool(b) for b, _ in row), sum(b+64 for b, _ in row if b)) for row in rows]
    five = [tuple(map(sum, zip(*(totals+totals)[i:i+5]))) for i in range(15)]
    refs, sizes = map(list, zip(*five))
    require(max(refs) <= LIMITS["references"] and max(sizes) <= LIMITS["waiting_B"], "preanchor")
    return [(max(xs), xs.index(max(xs))) for xs in (refs, sizes)]


def resources(events, capacities, expected):
    live = {}
    charged = set()
    current, high = Counter(), Counter()
    for n, (seq, queue, unit, member, cap, op, size, before, after) in enumerate(events, 1):
        slot = (queue, unit)
        key = slot, member
        require(integer(seq) == n and capacities[slot] == cap and integer(before) == current[slot], "balance")
        integer(size, 1)
        if op == "add":
            require(key not in charged and expected[key] == size, "member")
            live[key] = size
            charged.add(key)
            current[slot] += size
        elif op == "release":
            require(live.pop(key, None) == size, "release")
            current[slot] -= size
        else:
            require(op == "wait" and size+before > cap and key not in charged and expected[key] == size, "false full")
        require(current[slot] == integer(after, 0, cap), "occupancy")
        high[slot] = max(high[slot], after)
    require(not live and charged == set(expected), "missing charge or release")
    return high


@dataclass
class Credit:
    """One connection, initiator and direction, including infrastructure."""
    grant: int = 16384
    next: int = 0
    peak: int = 0
    time: int = 0
    stalls: list = field(default_factory=list)
    waits: dict = field(default_factory=dict)
    intervals: list = field(default_factory=list)
    live: set = field(default_factory=set)
    polls: set = field(default_factory=set)
    updates: list = field(default_factory=list)

    def __post_init__(self):
        require(self.grant == 16384, "installed credit")

    def event(self, at, op, index, maximum, member=None, poll=None, connected=True):
        require(integer(at) >= self.time and integer(maximum) == self.grant, "grant history")
        self.time = at
        integer(index)
        if op == "release":
            require(index in self.live, "release")
            self.live.remove(index)
        elif op == "update":
            self.updates.append((at, index))
            self.grant = max(self.grant, index)
        elif op == "cancel":
            require(member in self.waits, "wait")
            self.intervals.append((member, self.waits.pop(member), at))
        else:
            require(index == self.next and connected and member is not None
                    and poll is not None and (member, poll) not in self.polls, "open identity")
            self.polls.add((member, poll))
            require(op == ("refused" if index >= self.grant else "open"), "credit branch")
            if op == "refused":
                self.stalls.append((member, poll, at, index, maximum))
                self.waits.setdefault(member, at)
            else:
                if member in self.waits:
                    self.intervals.append((member, self.waits.pop(member), at))
                self.live.add(index)
                self.next += 1
                self.peak = max(self.peak, len(self.live))

    def finish(self):
        require(not self.waits and not self.live, "open balance")
        return dict(peak=self.peak, refused=len(self.stalls), stalled=len({s[0] for s in self.stalls}),
                    waits=self.intervals, pressure=bool(self.stalls or self.peak*10 >= 9*16384))


class Spans:
    """A stream in one direction. All offsets are absolute on that stream."""
    def __init__(self, t0, drain):
        self.t0, self.drain = t0, drain
        self.cursor = self.time = self.seq = 0
        self.active = self.wait = None
        self.counts = defaultdict(Counter)
        self.seen = set()
        self.terminal = False
        self.hand = set()
        self.crossing = []
        self.waits = []

    def add(self, at, tag, amount):
        self.counts["final"][tag] += amount
        if at <= self.drain:
            self.counts["D"][tag] += amount
        self.counts["pre" if at < self.t0 else (at-self.t0)//100000][tag] += amount

    def record(self, seq, start, end, action, key, offset, amount=0, accepted=0):
        require(seq == self.seq+1 and self.time <= start <= end and offset == self.cursor
                and not self.terminal, "writer order")
        self.seq, self.time = seq, end
        integer(amount)
        integer(accepted, 0, amount)
        if action == "offer":
            require(not self.active and key not in self.seen and amount and key[0] in
                    ("prefix", "framing", "application", "control"), "overlap")
            self.seen.add(key)
            self.active = (key, amount)
            self.add(end, "offered", amount)
        elif action in ("cancel", "fin"):
            require(action != "fin" or not self.active, "short FIN")
            if self.active:
                self.add(end, "abandoned", self.active[1])
                self.active = None
            self.terminal = True
        elif action == "handoff":
            require(not self.active and key in self.seen and key not in self.hand, "handoff")
            self.hand.add(key)
        else:
            require(self.active == (key, amount) and action in ("positive", "pending", "error")
                    and bool(accepted) == (action == "positive"), "suffix")
            if start <= self.drain < end:
                self.crossing.append((seq, start, end, offset, accepted))
            if action == "pending":
                if self.wait is None:
                    self.wait = end
                return
            if accepted:
                self.cursor += accepted
                self.add(end, key[0], accepted)
                self.active = None if amount == accepted else (key, amount-accepted)
        if self.wait is not None:
            self.waits.append((self.wait, end))
            self.wait = None

    def inventory(self, when):
        c = self.counts[when].copy()
        c["accepted"] = sum(c[k] for k in ("prefix", "framing", "application", "control"))
        c["pending"] = c["offered"]-c["accepted"]-c["abandoned"]
        require(c["pending"] >= 0, "pending")
        return c


def receipts(expected, rows, horizon):
    counts = Counter()
    valid = set()
    for key, at, status, size in rows:
        require(key in expected and status in ("valid", "invalid", "partial", "pending"), "binding")
        require(integer(size, 1, expected[key]) and (status != "valid" or size == expected[key]), "size")
        if at <= horizon:
            if status == "valid":
                if key in valid:
                    counts["duplicate"] += size
                    continue
                valid.add(key)
            counts[status] += size
    counts["missing"] = sum(expected.values())-counts["valid"]
    return counts
