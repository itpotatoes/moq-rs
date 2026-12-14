"""Independent, operation-ordered replay. Use the raw syscall stamps, never a rate summary."""
from collections import Counter, deque
from dataclasses import dataclass, field
from itertools import count

from i1.common import integer, require
from i2 import schema as c
from .protocol import BUCKET, DELAY, SIDES, UNIT, WALL, settings

FULL = BUCKET * UNIT
MAX_ROWS = 1 << 20
ACTIONS = {"input": 9, "debit": 7, "send": 6, "poll": 7, "edge": 5, "interrupt": 2, "done": 2}


def eligibility(t, rate, credit, size, edges):
    """From actual prior debit or head receipt, whichever came last."""
    for edge, new in edges:
        if credit+(edge-t)*rate >= size*UNIT:
            break
        credit += (edge-t)*rate
        t, rate = edge, new
    return t + (max(0, size*UNIT-credit)+rate-1)//rate


def tails(values, active=True):
    if not values:
        return dict(n=0, p99=None, maximum=None, warning=False, bad=False)
    data = sorted(values)
    p99 = data[(len(data)*99-1)//100]
    return dict(n=len(data), p99=p99, maximum=data[-1], warning=active and p99 > 2000,
                bad=active and (p99 > 5000 or data[-1] > 20000))


def required(stage, side, kind):
    if side and stage not in ("light", "media"):
        return False
    return not (side and kind == "eligibility")


def wake(decision, due, props, edges):
    # Tuple priority is the tie rule. Unused directions cannot hide active timers.
    options = [(decision+10_000, 3, 0)]
    if edges:
        options.append((edges[0][0], 0, 0))
    if due is not None:
        options.append((due, 1, 0))
    options.extend((p[0][0], 2, side) for side, p in enumerate(props) if p)
    return min(options)


@dataclass
class Trace:
    plan: dict
    start: int
    end: int = 0
    peak: int = 0
    counts: list = field(default_factory=lambda: [0, 0])
    inputs: list = field(default_factory=list)   # (receipt, side, id, size, drop)
    services: list = field(default_factory=list)  # (at, id, size)
    sent: list = field(default_factory=list)     # (post-send, side, id, size, due, decision)
    queue: list = field(default_factory=list)
    edges: list = field(default_factory=list)
    series: dict = field(default_factory=lambda: {
        (i, k): [] for i in range(2) for k in ("timer", "eligibility", "propagation", "wait", "idle")})
    pending: list = field(default_factory=list)
    faults: list = field(default_factory=list)
    totals: list = field(default_factory=lambda: [Counter(), Counter()])
    bins: dict = field(default_factory=dict)
    high_water: list = field(default_factory=lambda: [[0, 0], [0, 0]])

    def add(self, at, side, action, size):
        for dest in self.totals[side], self.bins.setdefault(((at-self.plan["t0"])//100_000, side), Counter()):
            dest[action] += 1
            dest[action+"_B"] += size

    def rates(self):
        """100 ms bins anchored at t0, including empty, setup and drain bins."""
        t0 = self.plan["t0"]
        for index in range((self.start-t0)//100_000, (self.end-t0)//100_000+1):
            for side, name in enumerate(SIDES):
                counts = self.bins.get((index, side), Counter())
                yield dict(index=index, direction=name, counts=dict(counts),
                           offered_bps=80*counts["input_B"], serviced_bps=80*counts["service_B"])

    def timing(self):
        for (side, kind), samples in self.series.items():
            active = kind not in ("idle", "wait")
            info = tails([v for _, v in samples], active)
            status = ("active" if active else kind) if samples else (
                "missing" if active and required(self.plan["stage"], side, kind) else "NA")
            yield dict(direction=SIDES[side], kind=kind, status=status, **info)

    def close(self):
        for row in self.timing():
            name = row["direction"]+"/"+row["kind"]
            if row["bad"]:
                self.faults.append(name)
            if row["status"] == "missing":
                self.pending.append(name)
        for s in self.totals:
            for unit in ("", "_B"):
                require(s["input"+unit] == s["drop"+unit]+s["send"+unit]
                        and s["send"+unit] == s["service"+unit], "proxy conservation")
        return self


def replay(profile, stage, t0, start, rows, emit=None):
    """rows are (attempted ordinal, externally tagged Rust Op). emit(at, W1 record) is optional."""
    plan = settings(profile, stage, t0)
    integer(start, max(0, t0-WALL), t0-1)
    out = Trace(plan, start)
    rate, credit, cursor, last = plan["rate"], FULL, start, start
    edges = deque(plan["edges"])
    fifo, props, prop_bytes = deque(), [deque(), deque()], [0, 0]
    queued, head_due, prior_service = 0, None, 0
    prior_send = [0, 0]
    seen = set()
    crossing = None
    waiting_edge = None
    # A single raw Op may expand into several canonical events, or a
    # decision and return. Allocate in execution order across both legs.
    proxy_order = count(1)

    def propagate(side, at, packet, size, receipt):
        props[side].append((at+DELAY, packet, size, receipt))
        prop_bytes[side] += size
        n, b = len(props[side]), prop_bytes[side]
        require(n <= 16384 and b <= 16 << 20, "propagation capacity")
        peak = out.high_water[side]
        peak[0], peak[1] = max(peak[0], n), max(peak[1], b)
        out.add(at, side, "service", size)
        if emit:
            emit(at, c.Datagram(profile, stage, SIDES[side], packet, "propagate", size,
                                b-size, b, None, None, at+DELAY, next(proxy_order)))

    for expected, (seq, op) in enumerate(rows, 1):
        require(not out.end and integer(seq, 1) == expected and type(op) is dict and len(op) == 1,
                "proxy sequence")
        kind, data = next(iter(op.items()))
        require(kind in ACTIONS and type(data) is list and len(data) == ACTIONS[kind], "operation shape")
        index = int(kind not in ("input", "debit", "send"))
        out.counts[index] += 1
        require(out.counts[index] <= MAX_ROWS, "proxy journal ceiling")
        for v in (data[:-1] if kind in ("input", "poll") else data):
            integer(v)
        at = data[0]
        # A recv begun before an edge may cross it. The raw receipt
        # precedes processing that edge with the pre-admission backlog.
        overlap = (kind == "input" and crossing and at < crossing[1] and crossing[2] <= data[1]
                   and data[1] <= last <= data[7])
        lower = crossing[0] if overlap else last
        require(lower <= at <= t0+WALL, "operation clock")
        if kind == "edge":
            _, planned, new, backlog, balance = data
            require(edges and edges[0] == [planned, new] and planned <= at and backlog == queued,
                    "edge application")
            credit = min(FULL, credit+(planned-cursor)*rate)
            require(credit == balance, "edge credit")
            if at-planned > 5000:
                out.faults.append(("edge late", at))
            if queued:
                waiting_edge = planned
            edges.popleft()
            out.edges.append((planned, at, queued))
            if emit:
                emit(at, c.Timer(profile, stage, "down", "edge", "active", planned, at, new, queued, next(proxy_order)))
            crossing = (*crossing[:2], planned) if crossing else (last, planned, planned)
            last, cursor, rate = at, planned, new
            continue

        crossing = None
        require(not edges or edges[0][0] > at, "missing edge")
        # A correct minimum wake can mature several obligations. Recheck
        # eligible work first, even when propagation was due earlier.
        priority = wake(at, head_due, props, edges)
        if head_due is not None and head_due <= at:
            priority = (head_due, 1, 0)
        if priority[0] <= at:
            require(kind == ("debit" if priority[1] == 1 else "send"), "deferred work")
        if kind == "input":
            _, receipt, side, packet, size, before, after, admission, dropped = data
            require(at <= receipt <= admission <= t0+WALL and (not edges or edges[0][0] > receipt), "receipt time")
            require(side < 2 and 0 < size <= BUCKET and type(dropped) is bool, "datagram bounds")
            require(packet > 0 and packet not in seen, "duplicate packet")
            seen.add(packet)
            if stage == "media":
                require(packet == len(seen), "proxy packet sequence")
            last = admission
            out.add(receipt, side, "input", size)
            out.inputs.append((receipt, side, packet, size, dropped))
            require(before == (0 if side else queued) and dropped == (side == 0 and queued+size > plan["limit"]),
                    "admission")
            if dropped:
                out.add(receipt, side, "drop", size)
            elif not side:
                fifo.append((packet, size, receipt))
                queued += size
                out.peak = max(out.peak, queued)
                out.queue.append((receipt, queued))
            require(after == (0 if side else queued), "queue after")
            if emit:
                for action in ("input", "drop" if dropped else "queued" if not side else "debit"):
                    emit(receipt, c.Datagram(profile, stage, SIDES[side], packet, action, size,
                                             before, after, None, None, None, next(proxy_order)))
            if side:
                propagate(1, receipt, packet, size, receipt)
        elif kind == "debit":
            _, packet, before, after, balance, due, level = data
            require(fifo and head_due == due <= at and rate == level, "eligibility/rate")
            ident, size, receipt = fifo.popleft()
            require(ident == packet and before == queued and after == queued-size, "FIFO")
            credit = min(FULL, credit+(at-cursor)*rate)-size*UNIT
            require(credit >= 0 and credit == balance, "debit credit")
            if at-max(receipt, prior_service) > 20000:
                out.faults.append(("service gap", at))
            if waiting_edge is not None and at-waiting_edge > 5000:
                out.faults.append(("edge service", at))
            waiting_edge = head_due = None
            out.series[0, "eligibility"].append((at, at-due))
            out.series[0, "wait"].append((at, at-receipt))
            cursor = last = prior_service = at
            queued = after
            out.services.append((at, packet, size))
            out.queue.append((at, queued))
            if emit:
                emit(at, c.Datagram(profile, stage, "down", packet, "debit", size, before, after, credit, due, at+DELAY, next(proxy_order)))
            propagate(0, at, packet, size, receipt)
        elif kind == "send":
            _, sent, side, packet, size, due = data
            require(side < 2 and priority == (due, 2, side) and due <= at <= sent <= t0+WALL, "early send")
            target, ident, n, receipt = props[side].popleft()
            require((target, ident, n) == (due, packet, size), "propagation FIFO")
            if sent-max(prior_send[side], receipt+DELAY) > 20000:
                out.faults.append(("send gap", side, sent))
            out.series[side, "propagation"].append((sent, sent-due))
            out.sent.append((sent, side, packet, size, due, at))
            out.add(sent, side, "send", size)
            prior_send[side] = last = sent
            prop_bytes[side] -= size
            if emit:
                emit(sent, c.Datagram(profile, stage, SIDES[side], packet, "send", size,
                                      prop_bytes[side]+size, prop_bytes[side], None, None, due, next(proxy_order)))
        elif kind == "poll":
            _, decision, request, check, timeout, returned, cause = data
            require(at <= decision <= check <= returned <= t0+WALL, "poll clock")
            target, order, side = wake(decision, head_due, props, edges)
            require(request == target and timeout == max(0, request-check), "requested wake")
            require(cause in ("input", "timer", "interrupt", "recheck")
                    and ((cause == "recheck") == (timeout == 0))
                    and (timeout or returned == check), "effective wait")
            active = order < 3 or bool(fifo or any(props))
            if cause == "timer":
                require(returned >= request, "negative timer slip")
                out.series[side, "timer" if active else "idle"].append((returned, returned-request))
            if emit:
                # Idle is an exercise class. Every poll needs its actual return cause.
                action = "interruption" if cause == "interrupt" else "wake"
                reason = {"timer": "expired", "input": "input_ready",
                          "interrupt": "interrupted", "recheck": "recheck"}[cause]
                poll = c.PollTiming(next(proxy_order), decision, check, timeout or None, reason)
                emit(returned, c.Timer(profile, stage, SIDES[side], action, "active" if active else "idle",
                                       request, returned, rate if not side else None, queued if not side else 0,
                                       next(proxy_order), poll))
            last = returned
        else:
            _, last = data
            require(at <= last <= t0+WALL, "receive clock")
            if kind == "done":
                require(not edges and not fifo and not any(props) and not any(prop_bytes), "unresolved drain")
                out.end = last
        if fifo and head_due is None:
            _, size, receipt = fifo[0]
            base = max(receipt, prior_service)
            balance = min(FULL, credit+(base-cursor)*rate)
            head_due = eligibility(base, rate, balance, size, edges)
    require(out.end > 0, "missing drain")
    return out.close()
