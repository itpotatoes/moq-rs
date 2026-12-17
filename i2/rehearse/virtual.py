"""Deterministic W6 fixture for earlier rows only. No socket, process or wall wait.

Use the protocol's fixed offer groups, ideal zero-cost operations, and the same
minimum-wake rule as the independent verifier. The entire resulting journal is
subject to unmodified suite.evaluate, handoff and deployment.checked_handoff.
"""
from collections import deque
from contextlib import ExitStack

from i1.common import encode, require
from i2 import schema as c
from i2.link import protocol as p, replay, verify
from i2.tests.link import fixtures


def capture(directory, grant, stage, start):
    profile = grant.attempt.slot.profile
    t0 = start + 1_000
    plan = p.settings(profile, stage, t0)
    with (directory/"settings").open("xb") as f:
        f.write(encode(plan))
    counts = dict(tx=0, rx=0, proxy=0)
    with ExitStack() as files:
        handles = {}

        def write(name, data):
            n = counts[name]
            if n % verify.SHARD == 0:
                path = directory/f"{name}.{n//verify.SHARD:04d}"
                handles[name] = files.enter_context(path.open("xb"))
            counts[name] += 1
            handles[name].write(encode(data))

        def op(kind, *data):
            write("proxy", [counts["proxy"]+1, {kind: data}])

        at = charged = start
        rate, credit = plan["rate"], replay.FULL
        edges = deque(plan["edges"])
        fifo, props = deque(), [deque(), deque()]
        queued, due = 0, None
        offers = iter(p.offers(profile, stage))
        offer = next(offers)
        last_tx = t0
        while offer or fifo or any(props) or edges:
            wake, priority, side = replay.wake(at, due, props, edges)
            if wake > at:
                if offer and t0 + offer[0] < wake:
                    at = t0 + offer[0]
                    _, leg, size = offer
                    packet = counts["tx"] + 1
                    write("tx", dict(tx=[packet, leg, size, at, at, at]))
                    last_tx = at
                    before = queued
                    drop = not leg and queued + size > plan["limit"]
                    if leg:
                        props[leg].append((at+p.DELAY, packet, size))
                    elif not drop:
                        fifo.append((packet, size))
                        queued += size
                    op("input", at, at, leg, packet, size, 0 if leg else before, 0 if leg else queued, at, drop)
                    offer = next(offers, None)
                else:
                    op("poll", at, at, wake, at, wake-at, wake, "timer")
                    at = wake
            elif priority == 0:
                planned, new = edges.popleft()
                credit = min(replay.FULL, credit+(planned-charged)*rate)
                charged, rate = planned, new
                op("edge", at, planned, new, queued, credit)
            elif priority == 1:
                packet, size = fifo.popleft()
                credit = min(replay.FULL, credit+(at-charged)*rate)-size*p.UNIT
                op("debit", at, packet, queued, queued-size, credit, due, rate)
                charged, queued, due = at, queued-size, None
                props[0].append((at+p.DELAY, packet, size))
            else:
                target, packet, size = props[side].popleft()
                op("send", at, at, side, packet, size, target)
                write("rx", dict(rx=[packet, side, size, at]))
            if fifo and due is None:
                balance = min(replay.FULL, credit+(at-charged)*rate)
                due = replay.eligibility(at, rate, balance, fifo[0][1], edges)
        through = max(at, last_tx+p.DRAIN)
        op("done", through, through)

    # Same virtual arm/final envelope as i2.tests.link.fixtures.capture,
    # with the scratch Attempt and its checkout-specific protocol digest.
    sockets = []
    for port in plan["ports"]:
        inode = start+port
        requested, readback = fixtures.mock_platform()
        arm = dict(port=port, requested=requested, readback=readback, overflow=1,
                   inode=inode, drops=0, at=start-2)
        sockets.append([arm, [inode, 0, through+1]])
    stop = through+10
    require(stop < grant.work_deadline, "virtual stage overrun")
    data = dict(header=c.Header.for_attempt(grant.attempt, "proxy."+stage).as_dict(),
                pin=grant.protocol, start=start, through=through, stop=stop,
                process=f"{start:016x}", rows=counts, lost=0, truncated=0,
                exit=0, eagain=True, sockets=sockets)
    with (directory/"capture").open("xb") as f:
        f.write(encode(data))
    return stop
