"""Construct normalized W2–4 witnesses, only for offline lifecycle-A tests.

The W8 joined libtests provide real Generation rows but no media transport.
These fabricated, deterministic events are never a production evidence source.
"""
from collections import Counter, defaultdict
from dataclasses import replace
from itertools import count

from i1.common import digest, encode
from i2 import schema as c
from i2.capture.integrate import seal, disposal_digest
from i2.replay.choice import Report, choose, cyclic, g, track
from i2.replay.evidence import inventory, path, ref
from i2.replay.sub import binding_digest
from i2.tests.replay.support import control


def media(inp, schedule, generations=(), *, missing=False):
    att, t = inp.attempt, inp.timeline
    roles = ("relay", "shared", "v0", "v1", "v2")
    headers = {r: c.Header.for_attempt(att, r) for r in roles}
    producers = {cls: p for p in reversed(c.PRODUCERS) for cls in c.PRODUCERS[p]}
    rows = {r: [] for r in roles}
    gen = {e.record.schedule.key: e.record for e in generations}
    jobs = {e.record.schedule.key: e.record for e in schedule.rows}
    bindings, sessions, cursors = {}, {}, Counter()
    deltas, reads = defaultdict(list), defaultdict(list)
    history = defaultdict(list)
    cert = defaultdict(set)

    def emit(role, record, at):
        e = c.Event(headers[role], len(rows[role])+1, at, producers[type(record)], record)
        rows[role].append(e)
        return ref(e)

    def event(addr):
        return rows[addr.role][addr.seq-1]

    def order(at, domain="relay"):
        return c.Order(at, next(sequences), domain)

    def key(viewer, kind, i, tier=None):
        return c.OpportunityKey(att.slot.stable_id, viewer, kind, i, tier)

    def generation(k, role):
        s = jobs[k].schedule
        record = gen[k] if gen else c.Generation(s, s.scheduled_us, "generated")
        return emit(role, record, record.generated_us)

    for n in range(4):
        client = "shared" if n == 0 else f"v{n-1}"
        session = sessions[n] = c.Session(att.run, n, 1, n+1)
        group = []
        for j in range(33+bool(n)):
            suffix = "tick" if j == 0 else track(j) if j <= 32 else f"view.v{n-1}"
            direction = "source_to_relay" if not n else "viewer_to_relay" if j == 33 else "relay_to_viewer"
            b = c.Incarnation(session, "viewer_to_relay" if n else "relay_to_source",
                              direction, j*2+int(not n), j*2+int(not n), j+1, suffix)
            group.append(b)
            bindings[n, j] = b
            for action, stage, at in (("publish" if j == 33 else "add", "allocate", t.t0_us-50000),
                                      ("ok", "response", t.t0_us-10000)):
                seq = j+1+100*(stage == "response")
                row = control(b, 0, action, stage, c.Order(at, seq, "viewer"))
                emit(client if n else "relay", row, at)
        for side in ("client", "relay"):
            row = c.SessionReadback(session, side, 100, 100, 16384, 16384, 16384, 16384,
                                    int(not n), 33, int(bool(n)), binding_digest(group))
            emit(client if side == "client" else "relay", row, t.t0_us-1)
    sequences = count(1000)

    def transfer(k, at, join=None, validation=None):
        n, way = route = path(k)
        visual = k.media == "visual"
        b = bindings[n, k.tier or (33 if k.media == "report" else 0)]
        dst = f"v{n-1}" if way == "relay_to_viewer" else "relay"
        src = "shared" if not n else "relay" if dst != "relay" else f"v{n-1}"
        loc = c.Location(k.index, 0) if visual else c.Location(0, k.index)
        w = c.PhysicalKey(k, b, 1, loc)
        stream = 4*(1+k.index*32+k.tier)+3 if visual else 3
        size = jobs[k].app_B

        def delta(action, poll=None):
            ordinal = c.Order(at, len(deltas[route])+1, "transport")
            item = c.RangeDelta(w, ordinal, stream, 0, size, action, poll)
            deltas[route].append(event(emit(src, item, at)))

        def poll(stage, amount, result="progress"):
            return emit(src, c.Poll(w, stage, stream, order(at), at, 0, amount, amount, result, False, 0), at)

        if visual:
            emit(src, c.Admission(w, None, join, validation, order(at)), at)
            charge_id = next(sequences)
            emit(src, c.Charge(w, "writer", charge_id, "acquire", size, order(at)), at)
        delta("offer")
        if visual or not k.index:
            poll("Open", 0, "acquired")
            poll("Prefix", 8)
        delta("accept", poll("Application", size))
        delta("ack")
        if visual:
            emit(src, c.Charge(w, "writer", charge_id, "release", size, order(at)), at)
        if missing and k.viewer == 2 and visual:
            return None, None
        raw = c.RawStream(b.session, way, stream)
        cursor = cursors[raw]
        if not cursor:
            reads[route].append(event(emit(dst, c.RawIO(raw, 1, "accept", 0, 0, None, "ok"), at)))
        io = c.RawIO(raw, 2 if visual else k.index+2, "read", cursor, size, b, "ok")
        cursors[raw] += size
        last = emit(dst, io, at)
        complete = emit(dst, c.ReceiveComplete(raw, loc, last, at, size), at)
        rr = c.ReceiptRef(w, stream, complete, at)
        validated = emit(dst, c.Validation(rr, True, "ok", at), at)
        reads[route].extend(map(event, (last, complete, validated)))
        return complete, validated

    def tick(j):
        at = t.t0_us+j*1000000//90
        k = key(None, "tick", j)
        generation(k, "shared")
        receipt = transfer(k, at+100)
        for v in range(3):
            transfer(replace(k, viewer=v), at+100)
        return receipt

    for i, frame in enumerate(inp.frames):
        due = t.t0_us+g(i)
        choices, joins = {}, {}
        for v in range(3):
            generation(key(v, "picture", i), "shared")
            ch = choices[v] = choose(c.Arm.L1, v, i, t.t0_us, frame, {"relay": history[v]})
            ver = c.IntentVersion(att.run, v, i, 1+i, "actual")
            trigger = emit("relay", c.DecisionTrigger(ver, ch.site, order(due+1), due, i,
                           ch.cutoff, due, None, ch.history), due+1)
            actual = c.Intent(ver, trigger, ch.candidate, ch.winner, ch.mask, frame.occupied, ch.layers,
                              ch.reason, order(due+1), True, False, None)
            joins[v] = emit("relay", actual, due+1)
        for v in range(3):
            role = f"v{v}"
            k = key(v, "report", i)
            mask = inp.truth[v][i]
            generated = generation(k, role)
            sample = emit(role, c.ReportSample(v, i, mask, generated, True, "committed"), due+2)
            emit(role, c.ReportCommit(v, i, mask, generated, None, sample, order(due+2, "viewer"), None), due+2)
            complete, validation = transfer(k, due+3)
            stamp = order(due+4)
            row = c.ReportCommit(v, i, mask, generated, complete, validation, stamp, None)
            addr = emit("relay", row, due+4)
            history[v].append(Report(c.CommitRef(addr, i, stamp), mask))
        receipt, validation = tick(3*i)
        for v in range(3):
            a = emit("relay", c.Anchor(v, i, receipt, validation, order(due+101)), due+101)
            joins[v] = emit("relay", c.Join(v, i, a, joins[v], "activated",
                            order(due+102), due+150000), due+102)
        for tier in cyclic(i, frame.sizes):
            k = key(None, "visual", i, tier)
            _, validation = transfer(k, due+200)
            for v in range(3):
                clone = replace(k, viewer=v)
                emit("relay", c.GateInput(clone, validation, order(due+201), True), due+201)
                if tier in choices[v].layers:
                    transfer(clone, due+201, joins[v], validation)
        tick(3*i+1)
        tick(3*i+2)

    end = t.drain_us
    for (n, way), stream in deltas.items():
        session, cuts = sessions[n], []
        dst = f"v{n-1}" if way == "relay_to_viewer" else "relay"
        src = "shared" if not n else "relay" if dst != "relay" else f"v{n-1}"
        for kind in sorted({e.record.work.logical.media for e in stream}):
            part = [e for e in stream if e.record.work.logical.media == kind]
            total = sum(e.record.end_B for e in part if e.record.action == "offer")
            cut = c.DCut(session, way, kind, end, "sequenced_deltas", len(stream), inventory(part),
                         total, total, 0, 0, 0, ())
            cuts.append(emit(src, cut, end))
        refs = {}
        for name in ("transport_disposal", "terminal_fence", "socket_fence", "producer_close",
                     "child_joins", "releases"):
            evidence = ref(stream[-1])
            pin = disposal_digest(session, way, evidence, end, inventory([])) if name == "transport_disposal" else digest(encode(name))
            refs[name] = emit(src, c.Sample("resource", end, n, True, pin, evidence), end)
            cert[name].add(refs[name])
        emit(src, c.Settlement(session, way, tuple(cuts), inventory([]), proxy_drain=None,
                              live_tasks=0, live_bindings=0, live_writers=0, live_permits=0, live_leases=0, **refs), end)
        group = reads[n, way]
        parts = [[e for e in group if isinstance(e.record, cls)] for cls in (c.RawIO, c.ReceiveComplete, c.Validation)]
        hashes = tuple(map(inventory, parts))
        for h in ("deadline", "O", "D"):
            emit(dst, c.Coverage(session, dst, h, t.t0_us, end, len(parts[0]), len(parts[0]),
                                 *hashes, None, None, True, True, False), end)
    cert["normal_close"].update(cert["terminal_fence"])
    return {r: seal(headers[r], events, end) for r, events in rows.items()}, cert
