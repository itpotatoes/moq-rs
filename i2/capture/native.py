"""Bridge the compact meter envelope to typed capture evidence.

Feed verified native rows in attempted order. Keep each socket, role and
session separate. A final bad batch is fatal to this proof even if an earlier
fence happened to be clean. Other sessions remain independently auditable.
"""
from dataclasses import dataclass
from hashlib import sha256

from i1.common import digest, encode, integer, require
from i2 import schema as c
from . import transport as tx, telemetry as tm


@dataclass(frozen=True)
class Reading:
    evidence: c.Sample
    actual: int
    fence: bool
    branches: tuple
    ranges: tuple
    cumulative: tuple
    delta: tuple
    stats: dict
    writers: tuple

    def verify(self, inventory):
        """Use lock-prefix Inventory for tied sample/branch timestamps."""
        pending, known = [], []
        for media, summary in zip(("visual", "tick", "report"), self.stats["pending"], strict=True):
            totals, spans, _ = inventory.snapshot(self.actual, media)
            known.extend(spans)
            w, u, r = (totals[k] for k in ("writer", "unsent", "retry"))
            require(tuple(map(integer, summary)) == (w, u, r, w+u+r, totals["jobs"]),
                    "pending summary")
            pending.append(w+u+r)
        require(sorted(known) == sorted(self.ranges), "pending ranges")
        return tm.Batch(self.evidence.scheduled_us, self.actual, pending[0], self.branches,
                        self.cumulative, self.delta, fence=self.fence, valid=self.evidence.valid)


def causes(rows):
    sums = [0]*7
    for _, _, tag, _, _, _, mask, _ in rows:
        if tag == 5:
            integer(mask, 1, 31)
            for bit in range(5):
                sums[bit] += (mask >> bit) & 1
            sums[5] += int(mask.bit_count() > 1)
            sums[6] += 1
    return tuple(sums)


@dataclass(frozen=True)
class Disposal:
    ref: c.Ref
    at: int
    rows: tuple
    udp: tuple
    after_D_sha256: str


class MeterLog:
    """Parse a single endpoint's records, including its post-runtime tail."""
    def __init__(self, session, role, drain):
        self.session, self.role, self.drain = session, role, integer(drain)
        self.rows, self.readings = [], []
        self.end_summary = None
        self.chunks, self.ranges, self.tail = [], [], []
        self.observer = self.actual = self.counter = self.stats = self.disposal = None
        self.prior = (0,)*16
        self.failed = False
        self.seen = 0
        self.retired = {}

    def put(self, seq, stamp, kind, x):
        """Feed only this link's rows plus all process-wide tails/disposals."""
        require(not self.failed, "prior capture error")
        self.failed = True
        require(integer(seq) > self.seen, "native row order")
        self.seen = seq
        ref = c.Ref(self.role, seq)
        if kind == "i2_disposals":
            require(self.disposal and self.end_summary is None and x["ok"] is True and
                    integer(x["overflow"]) == 0 and integer(x["expected"], 1, 4) == integer(x["seen"]),
                    "process disposal inventory")
            self.end_summary = ref
        elif kind in ("stopped", "reset"):
            if (kind == "stopped" and x["status"] == "ack") or (kind == "reset" and x["reset"]):
                key = x["stream"], kind
                self.retired[key] = min(stamp, self.retired.get(key, stamp))
        elif kind in ("i2_tail", "i2_disposal") and x["observer"] == self.observer:
            require(self.disposal is None, "duplicate disposal")
            if kind == "i2_tail":
                self.tail.extend(tx.unpack(x["data"], 8))
            else:
                self.close(ref, stamp, x)
        elif kind in ("i2_branches", "i2_pending", "i2_counters", "i2_stats", "writer_interval"):
            expected = self.session.relay_session if self.role == "relay" else self.session.client_session
            require(self.disposal is None and x["connection"] == self.session.connection
                    and x["session"] == expected, "session scope")
            actual = integer(x["actual"], 0, stamp)
            if self.actual is None:
                self.actual = actual
            require(self.actual == actual, "split meter batch")
            if kind == "i2_branches":
                require(not self.ranges and not self.counter, "late branches")
                self.chunks.append((x["first"], x["data"]))
            elif kind == "i2_pending":
                require(not self.counter, "late pending")
                self.ranges.extend(tx.unpack(x["data"], 5))
            elif kind == "i2_counters":
                require(not self.counter, "duplicate counters")
                self.counter = x
            elif kind == "i2_stats":
                require(self.counter and self.stats is None, "missing or duplicate stats")
                self.stats = x
            else:
                self.commit(ref, x)
        self.failed = False

    def commit(self, ref, x):
        s, actual = self.stats, self.actual
        require(s is not None and s["ranges"] == len(self.ranges) and x["scheduled"] == s["scheduled"],
                "range count or writer interval")
        previous = self.readings[-1].actual if self.readings else 0
        require(actual >= previous and tuple(s["a6"][:4]) == (16384,)*4, "sample grants or clock")
        for field in ("flight", "cwnd", "rtt_us"):
            integer(s[field])
        rows = tx.branches(self.chunks, len(self.rows)+1, self.counter["last"], actual, s["lost"], previous)
        if self.observer is None:
            require(rows and rows[0][2] == 12, "I2 observer not armed")
            self.observer = integer(rows[0][3], 1)
        require(sum(r[2] == 12 for r in rows) == int(not self.readings), "observer identity")
        total, delta = tx.unpack(self.counter["data"], 16)
        valid = (not s["duplicate"] and (s["inventory"] or 0 <= actual-s["scheduled"] < tm.GRID_US)
                 and causes(rows) == delta[:7] and all(a+b == y for a, b, y in zip(self.prior, delta, total)))
        writers = tuple(tuple(map(integer, values)) for values in x["classes"])
        require(len(writers) == 3 and all(len(v) == 3 for v in writers), "writer counts")
        h = digest(encode([s, self.counter, self.ranges, rows, writers]))
        evidence = c.Sample("transport", s["scheduled"], self.session.connection, valid, h, ref)
        self.readings.append(Reading(evidence, actual, s["inventory"], tuple(rows),
                                     tuple(self.ranges), total, delta, s, writers))
        for at, _, tag, sid, *_ in rows:
            if tag in (4, 10):
                self.retired[sid, tag] = min(at, self.retired.get((sid, tag), at))
        self.prior = total
        self.rows.extend(rows)
        self.actual = self.counter = self.stats = None
        self.chunks.clear()
        self.ranges.clear()

    def close(self, ref, at, x):
        require(self.actual is None and self.readings and self.readings[-1].fence and
                self.readings[-1].evidence.valid and at >= self.readings[-1].actual, "final meter fence")
        require(x["lost"] == 0 and len(self.tail) == x["rows"], "tail loss")
        last = self.readings[-1].actual
        for i, row in enumerate(self.tail):
            require(i == row[7] and last <= row[0] <= at and row[2] < 12, "tail sequence")
            last = row[0]
        require(tuple(x["counters"]) == tuple(a+b for a, b in zip(self.prior, causes(self.tail))),
                "tail denial counters")
        udp = tuple(map(integer, x["udp"]))
        require(len(udp) == 4 and all(n >= m for n, m in zip(udp, self.prior[7:11])), "final UDP")
        h = sha256(encode([ref.as_dict(), at, x]))
        self.rows.extend(self.tail)
        for r in self.rows:
            if r[0] > self.drain:
                h.update(encode(r))
        self.disposal = Disposal(ref, at, tuple(self.tail), udp, h.hexdigest())

    def inventory(self, direction, jobs):
        require(not self.failed and self.disposal and self.end_summary and self.actual is None,
                "missing final disposition")
        # Retirement callbacks can append before or after their affected samples.
        # The branch clock, not the final ACK callback, dates retirement.
        retired = {}
        for (sid, cause), at in self.retired.items():
            retired[sid] = min(at, retired.get(sid, at))
        for reading in self.readings:
            for sid, *_ in reading.ranges:
                require(sid not in retired or reading.actual < retired[sid], "range after retirement")
        require(self.disposal.at > self.drain, "early disposal needs independent terminal proof")
        return tx.Inventory(self.session, direction, jobs, self.rows, self.drain, self.disposal.at)

    def settlement(self, direction, jobs, cuts, witnesses, balances, proxied):
        """W2/W3/W6 provide independently addressable terminal and join rows.
        Missing witnesses stay null. Verify membership and reference resolution
        against the actual sealed journals separately in W5.
        """
        inv = self.inventory(direction, jobs)
        tail = self.disposal
        refs = ("terminal_fence", "socket_fence", "proxy_drain", "producer_close", "child_joins", "releases")
        live = ("live_tasks", "live_bindings", "live_writers", "live_permits", "live_leases")
        s = c.Settlement(self.session, direction, tuple(cuts), tail.after_D_sha256, tail.ref,
                         *(witnesses.get(k) for k in refs), *(balances.get(k) for k in live))
        return s, tx.settlement(inv, cuts, s, proxied)


def source_rows(path, run, role, seal_hash, emit):
    """Only for the original typed I1 regression. Verify before emitting any
    reference. This does not authorize importing historical measurements.
    """
    from i1.records import replay, VERSION
    from hashlib import file_digest

    with (path/"seal").open("rb") as f:
        require(file_digest(f, "sha256").hexdigest() == seal_hash, "original seal")
    seal = replay(path, run, role, lambda _: None)
    hashes = []
    for i in range(seal["shards"]):
        with (path/f"{i:05}.i1").open("rb") as f:
            hashes.append(file_digest(f, "sha256").hexdigest())

    def row(values):
        seq, at, kind, _, fields = values
        source = c.SourceRow(VERSION, kind, hashes[(seq-1)//65536], role, seq, digest(encode(values)))
        emit(at, source, fields)

    require(replay(path, run, role, row) == seal, "original journal changed")
    return seal
