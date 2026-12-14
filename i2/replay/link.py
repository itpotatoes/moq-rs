"""W6 supplies full proxy and socket replay. Cross-check the selected media slot here."""
from collections import defaultdict
from i2 import schema as c
from .evidence import ref


def media_link(t):
    profile = t.attempt.slot.profile
    packets, series, edges = defaultdict(dict), defaultdict(list), []
    witnesses = set()
    positions = set()
    for e in t[c.Datagram] + t[c.Timer]:
        r = e.record
        if not t.check("link", r.profile == profile and r.stage == "media", "profile", ref(e)):
            continue
        for seq in (r.proxy_seq, r.poll.decision_seq if isinstance(r, c.Timer) and r.poll else None):
            if seq is not None:
                t.check("link", seq not in positions, "proxy_packet", ref(e))
                positions.add(seq)
        if isinstance(r, c.Datagram):
            pair = r.direction, r.packet_seq
            seen = packets[pair]
            t.check("link", r.action not in seen and r.bytes_B <= 4096, "proxy_packet", ref(e))
            seen[r.action] = e
            if r.action == "send" and r.due_us is not None:
                series[r.direction, "propagation"].append((e.at_us-r.due_us, ref(e)))
            if r.action == "debit" and r.eligible_us is not None:
                series[r.direction, "eligibility"].append((e.at_us-r.eligible_us, ref(e)))
        elif r.poll and r.poll.cause == "error":
            t.check("link", False, "timer_clock", ref(e))
        elif r.exercise == "active" and r.action != "interruption":
            if not t.check("link", True if r.actual_us is not None else None, "timer_clock", ref(e)):
                continue
            if r.action == "edge":
                edges.append((r.requested_us, r.rate_bps))
                t.check("link", 0 <= r.actual_us-r.requested_us <= 5000, "applied_edge", ref(e))
            elif r.poll:
                if r.slip_us is not None:
                    series[r.direction, r.action].append((r.slip_us, ref(e)))
            else:
                series[r.direction, r.action].append((r.actual_us-r.requested_us, ref(e)))
        elif r.exercise == "missing":
            t.check("link", None, "missing_timer", ref(e))
    if profile is None:
        t.check("link", not packets and not series, "direct_path")
        return {}
    if "link.media" in t.seals or any(e.header.role == "link.media" for e in t[c.Datagram]):
        grades = [e for e in t[c.Sample] if e.header.role == "link.media"]
        ok = ("link.media" in t.seals and [x.record.series for x in grades] == ["safety", "resource"]
              and all(x.producer == "W6" and x.at_us == x.record.scheduled_us and
                      x.record.evidence == c.Ref("link.media", 1) and
                      x.record.inventory_sha256 == grades[0].record.inventory_sha256 for x in grades))
        if t.check("link", True if ok else None, "media_grade"):
            for event, witness in zip(grades, ("media_fault", "media_pending")):
                t.check("link", True if event.record.valid else False if witness == "media_fault" else None,
                        witness, ref(event))
    expected = next(s for s in c.SERVICES if s.profile == profile)
    planned = [(t.time.t0_us+e.offset_us, e.rate_bps) for e in expected.edges]
    t.check("link", True if sorted(edges) == planned else None if len(edges) < len(planned)
            else False, "edge_schedule")
    for (direction, _), seen in packets.items():
        incoming = seen.get("input")
        if not incoming:
            t.check("link", None, "orphan_packet")
            continue
        r = incoming.record
        drop = direction == "down" and r.before_B+r.bytes_B > expected.queue_B
        ok = (all(e.record.bytes_B == r.bytes_B for e in seen.values())
              and ("drop" in seen) == drop and ("send" in seen) != drop)
        t.check("link", ok, "packet_balance", ref(incoming))
        if "send" in seen:
            witnesses.add(direction)
            origin = seen.get("debit") if direction == "down" else incoming
            if t.check("link", True if origin else None, "missing_service", ref(incoming)):
                t.check("link", seen["send"].at_us >= origin.at_us+expected.propagation_us,
                        "early_send", ref(seen["send"]))
    if t.spec.fixture != c.Fixture.COMPARISON:
        t.check("exercise", witnesses == {"up", "down"}, "bidirectional", pending=True)
        t.check("exercise", bool(series), "active_timer", pending=True)
    for (_, action), values in series.items():
        timer_checks(t, action, values)
    return dict(series)


def timer_checks(t, action, values):
    from i2.validity import scope
    from itertools import groupby

    def due(item):
        slip, address = item
        return min(t.by_ref[address].at_us, t.by_ref[address].at_us-slip)

    # Equal requested times are indivisible. Nearest rank p99 exceeds
    # 5 ms iff strictly more than one percent of observations exceed it.
    start = None
    total = late = 0
    worst = False
    for at, group in groupby(sorted(values, key=due), due):
        address = None
        for slip, address in group:
            total += 1
            late += slip > 5000
            worst |= slip < 0 or slip > 20000
        bad = worst or late*100 > total
        if bad and start is None:
            start = at, address
        if not bad and start is not None:
            begin, evidence = start
            t.check("link", False, action, evidence,
                    affected=scope(start=begin, through=at-1, boundary=evidence))
            start = None
    if start is not None:
        begin, evidence = start
        t.check("link", False, action, evidence, affected=scope(start=begin, boundary=evidence))
