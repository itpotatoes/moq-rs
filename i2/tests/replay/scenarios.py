"""Adversarial synthetic controls adapted from the independent R1 probes."""
from collections import defaultdict
from dataclasses import replace
from types import SimpleNamespace as NS
from i1.common import digest, encode
from i2 import schema as c
from i2.replay import Receiver, Work, Wire, Frame, exercises, Decisions, Inputs, replay, MeterBin
from i2.replay.timing import check_order
from i2.replay.evidence import inventory
from i2.replay.choice import g, track, choose
from i2.replay.sub import binding_digest, add_results
from i2.validity import EntryFacts, scope
from i2.tests.replay.support import Events, T, SESSION, binding, RUN, HASH, control

def gate(case):
    f = Events(c.Arm.FULL)
    b = binding(26)
    k = c.OpportunityKey(f.slot, 0, 'visual', 0, 13)
    w = c.PhysicalKey(k, b, 1, c.Location(0, 0))
    version = c.IntentVersion(RUN, 0, 0, 1, 'actual')

    def at(n, dt=10):
        return c.Order(T + dt, n, 'relay')
    a = f.emit(c.Anchor(0, 0, c.Ref('source', 1), c.Ref('source', 2), at(6 if case == "late_anchor" else 2)))
    tr = f.emit(c.DecisionTrigger(version, 'scheduled', at(3), T, 0, c.Use.IGNORE, T, None, None))
    intent = c.Intent(version, tr, None, None, None, 64, (13, 14), 'FULL', at(4), case != 'cancel_no_cause', False, None)
    decision = f.emit(intent, T + 10)
    join = f.emit(c.Join(0, 0, tr if case == 'wrong_anchor' else a, decision, 'cancelled' if case == 'cancel_no_cause' else 'activated', at(1 if case == 'reversed_join' else 5), T + 150000))
    up = replace(k, viewer=None)
    wb = c.Incarnation(c.Session(RUN, 0, 2, 3), 'relay_to_source', 'source_to_relay', 27, 66, 1, b.track)
    wu = replace(w, logical=up, binding=wb)
    rr = c.ReceiptRef(wu, 8, c.Ref('source', 3), T + 3)
    evidence = f.emit(c.Validation(rr, True, 'ok', T + 4), T + 4)
    if case != 'dropped_gate':
        f.emit(c.GateInput(k, evidence, at(8 if case == "late_anchor" else 6), True))
    received = {up: [(rr, evidence)]}
    if case not in ('dropped_gate', 'cancel_no_cause', 'lost_admit', 'late_anchor'):
        dt = 1000000 if case == 'late_admit' else 10
        f.emit(c.Admission(w, None, join, evidence, at(7, dt)))
        f.emit(c.Charge(w, 'writer', 1, 'acquire', 64, at(8, dt)))
        if case == 'free_before_open':
            f.emit(c.Charge(w, 'writer', 1, 'release', 64, at(9, dt)))
        f.emit(c.Poll(w, 'Open', 7, at(10, dt), T + dt, 0, 0, 0, 'acquired', False, 0), T + dt)
        if case == 'reset_then_write':
            f.emit(c.Poll(w, 'Reset', 7, at(11, dt), T + dt, 0, 0, 0, 'reset', False, 0), T + dt)
        if case not in ('open_only', 'no_prefix'):
            f.emit(c.Poll(w, 'Prefix', 7, at(12, dt), T + dt, 0, 8, 8, 'progress', False, 0), T + dt)
        if case != 'open_only':
            f.emit(c.Poll(w, 'Application', 7, at(13, dt), T + dt, 0, 64, 64, 'progress', False, 0), T + dt)
        if case != 'free_before_open':
            f.emit(c.Charge(w, 'writer', 1, 'release', 64, at(14, dt)))
        if case == 'open_only':
            received[k] = [(c.ReceiptRef(w, 7, c.Ref('v0', 2), T + 100), c.Ref('v0', 3))]
    t = f.trace()
    check_order(t)
    wire = NS(sub=False, complete=True, bindings={b}, installs={}, fences={})
    ch = choose(c.Arm.FULL, 0, 0, T, Frame({13: 64, 14: 64}, {6: 1}), {})
    dec = NS(choices={(0, 0): (ch, intent)}, records={(0, 0): t.by_ref[decision]}, anchors={(0, 0): t.by_ref[a]})
    work = Work(t, {k: 64}, wire, dec, NS(positive=received))
    return (t, work, k)

def history(case):
    f = Events('life')
    b = binding(66, 'view.v0')
    k = c.OpportunityKey(f.slot, 0, 'report', 0)
    w = c.PhysicalKey(k, b, 1, c.Location(0, 0))
    raw = c.RawStream(SESSION, b.data_direction, 7)
    report_gen = None
    for v in range(3):
        for i in range(30):
            kk = c.OpportunityKey(f.slot, v, 'report', i)
            s = c.Schedule(kk, T, g(i), T + g(i), i + 1, T + g(i) + 150000)
            gen = f.emit(c.Generation(s, s.scheduled_us + 500, 'ok'), s.scheduled_us + 500)
            real = v == i == 0
            sm = f.emit(c.ReportSample(v, i, 7, gen, True, 'committed' if real else 'terminal'), s.scheduled_us + 510)
            if real:
                report_gen = gen
                f.emit(c.ReportCommit(0, 0, 7, gen, None, sm, c.Order(T + 600, 1, 'viewer'), None))
    at = T + 30000 if case == 'read_before_poll' else T + 800
    f.emit(c.Poll(w, 'Application', 7, c.Order(at, 2, 'viewer'), at + 2, 0, 32, 32, 'progress', False, 0), at + 2)
    f.emit(c.RawIO(raw, 1, 'accept', 0, 0, None, 'ok'), T)
    last = f.emit(c.RawIO(raw, 2, 'read', 0, 32, b, 'ok'), T + 20000)
    obj = f.emit(c.ReceiveComplete(raw, w.location, last, T + 20000, 32), T + 20000)
    val = f.emit(c.Validation(c.ReceiptRef(w, 7, obj, T + 20000), True, 'ok', T + 20001), T + 20001)
    if case != 'lost_commit':
        order = c.Order(T + 20002, 3, 'relay')
        addr = f.emit(c.ReportCommit(0, 0, 7, report_gen, obj, val, order, None))
        cr = c.CommitRef(addr, 0, order)
    for v in range(3):
        for i in range(30):
            due = T + g(i)
            ver = c.IntentVersion(RUN, v, i, 1 + i, 'actual')
            visible = case != 'lost_commit' and v == 0 and (i >= 1)
            candidate = cr if visible and i >= 3 else None
            winner = candidate if i <= 6 else None
            history = c.History(3 if visible else 0, digest(encode([cr.as_dict()] if visible else [])), (int(bool(candidate)),) + (0,) * 13)
            start = 4 + 2 * i if i else 1
            when = due + 1
            if case == 'reverse_pictures' and i in (4, 5):
                when = T + g(5) + 6 - i
                start = 4 + 2 * (9 - i)
            tr = f.emit(c.DecisionTrigger(ver, 'replay' if case == 'site' and i == 3 else 'scheduled', c.Order(when, start, 'relay'), due, i, c.Use.RELAY, due, None, history))
            why = 'startup' if i < 3 else 'missing' if not candidate else 'usable' if winner else 'stale'
            f.emit(c.Intent(ver, tr, candidate, winner, 7 if winner else None, 1, (1, 2), why, c.Order(when + 1, start + 1, 'relay'), True, False, None), when + 1)
    t = f.trace()
    check_order(t)
    rx = Receiver(t, {k: 32}, {b}, {1: SESSION})
    d = Decisions(t, [Frame({1: 64, 2: 64}, {0: 10})] * 30, {v: (7,) * 30 for v in range(3)}, rx)
    delay = next((x for x in d.delays(defaultdict(list, {k: t[c.Poll]}), {}) if x['domain'] == 'relay'))
    return (t, d, delay)

def switch(case):
    f = Events()
    frame = Frame(dict.fromkeys(range(1, 9), 64), dict.fromkeys(range(4), 3))

    def order(at, n, d='relay'):
        return c.Order(T + at, n, d)
    for n in range(4):
        s = c.Session(RUN, n, 1, n + 1)
        count = 9 if n == 1 else 33
        bindings = []
        for j in range(count + int(n != 0)):
            name = 'tick' if j == 0 else f'view.v{n - 1}' if j == count else track(j)
            b = binding(2 * j, name, 100 + j, s) if n else c.Incarnation(s, 'relay_to_source', 'source_to_relay', 2 * j + 1, j, j + 1, name)
            bindings.append(b)
            f.emit(control(b, 0, 'publish' if j == count else 'add', 'allocate', order(-50000, 1 + j, 'viewer')))
            f.emit(control(b, 0, 'ok', 'response', order(-1000, 100 + j, 'viewer')))
            if n == 1 and 1 <= j < count:
                f.emit(control(b, 0, 'add', 'enqueue', order(-45000, 35 + j, 'viewer')))
                f.emit(control(b, 0, 'add', 'dequeue', order(-44000, 44 + j, 'viewer')))
                f.emit(control(b, 0, 'add', 'encoded', order(-42000, 55 + j, 'viewer')))
                dec = f.emit(control(b, 0, 'add', 'decode', order(-30000, j)))
                avail = f.emit(c.Availability(b, 1, (), ()), T - 20000)
                f.emit(c.Install(b, 0, dec, 'AbsoluteStart', None, c.Location(0, 0), 1, order(-20000, 30 + j), avail))
        for side in ('client', 'relay'):
            f.emit(c.SessionReadback(s, side, 8192, 8192, *[16384] * 4, int(not n), count, int(bool(n)), binding_digest(bindings)), T - 1)
        if n == 1:
            old = bindings[1]
            new = binding(20, track(9), 200, s)
    d = g(3)
    ver = c.IntentVersion(RUN, 0, 3, 4, 'actual')
    trigger = f.emit(c.DecisionTrigger(ver, 'viewer_fifo', order(d + 1, 198, 'viewer'), T + d, 3, c.Use.LOCAL, T + d, None, c.History(0, HASH, (0,) * 14)))
    f.emit(c.Intent(ver, trigger, None, None, None, 15, (1, 2), 'missing', order(d + 2, 199, 'viewer'), True, False, (1, 2)), T + d + 2)
    target, decision = (None, None) if case == 'teardown' else (3, ver)
    f.emit(control(old, target, 'remove', 'enqueue', order(d + 5, 200, 'viewer'), decision=decision))
    f.emit(control(old, target, 'remove', 'dequeue', order(d + 6, 201, 'viewer'), decision=decision))
    f.emit(control(old, target, 'remove', 'encoded', order(d + 6, 202, 'viewer'), decision=decision))
    dec = f.emit(control(old, target, 'remove', 'decode', order(d + 10006, 201), decision=decision))
    if case != 'no_fence':
        if case == 'unrelated_fence':
            f.emit(c.Fence(old, 'reset', c.Ref('fixture', 1), order(d + 10007, 202), 2))
        else:
            f.emit(c.Fence(old, 'removal', dec, order(d + 10007, 202), 2))
    for n, stage in enumerate(('allocate', 'enqueue', 'dequeue', 'encoded')):
        if stage == 'encoded' and case == 'no_send':
            continue
        f.emit(control(new, 3, 'add', stage, order(d + 7 + min(n, 2), 203 + n, 'viewer'), decision=ver))
    at = d + 10010
    dec = f.emit(control(new, 3, 'add', 'decode', order(at, 205 if case == 'install_before_decode' else 203), decision=ver))
    avail = f.emit(c.Availability(new, 1, (2, 2) if case == 'fake_range' else (), ()), T + at)
    f.emit(c.Install(new, 3, dec, 'AbsoluteStart', None, c.Location(3, 0), 1, order(at, 204), avail))
    f.emit(c.Publication(RUN, 9, 'visible', 3, c.Location(3, 0), c.Location(3, 0), 2, order(at + 1, 206)))
    if case != 'no_offer':
        fake = case == 'skipped_only'
        f.emit(c.GroupOffer(new, 2 if fake else 3, 'skipped' if fake else 'eligible', 'fixture', order(at + 2, 207)))
    t = f.trace()
    check_order(t)
    wire = Wire(t, frame, 'AbsoluteStart')
    work = NS(rx=NS(positive={}), physical={}, opens=defaultdict(list), joined={})
    bits = exercises(t, [frame] * 420, wire, work, NS(choices={}), [], True, {})
    k = c.OpportunityKey(f.slot, 0, 'visual', 4, 1)
    return (t, wire, bits, k)

def scenario(case):
    f = Events(None)
    d = f.time.drain_us
    frames = (Frame({}, {}),) * 30 + (Frame(dict.fromkeys(range(1, 11), 16416), dict.fromkeys(range(5), 5)),) * 90

    def schedule(media, index, tier=None):
        k = c.OpportunityKey(f.slot, 0, media, index, tier)
        tick = media == 'tick'
        pts = index * 1000000 // (90 if tick else 30)
        tag = (index // 3 + 1 if index % 3 == 0 else 0) if tick else index + 1
        return c.Schedule(k, T, pts, T + pts, tag, T + pts + 150000)
    for i, frame in enumerate(frames):
        f.emit(c.Scheduled(schedule('picture', i), 0, frame.occupied), T - 5)
        for x in frame.sizes:
            f.emit(c.Scheduled(schedule('visual', i, x), 16416, frame.occupied), T - 5)
        for j in range(i * 3, i * 3 + 3):
            size = 32 + 2 * ((j + 1) * 8000 // 90 - j * 8000 // 90)
            f.emit(c.Scheduled(schedule('tick', j), size, None), T - 5)
        s = schedule('report', i)
        f.emit(c.Scheduled(s, 32, None), T - 5)
        gen = f.emit(c.Generation(s, s.scheduled_us, 'ok'), s.scheduled_us)
        sample = f.emit(c.ReportSample(0, i, 7, gen, True, 'committed'), s.scheduled_us)
        f.emit(c.ReportCommit(0, i, 7, gen, None, sample, c.Order(s.scheduled_us + 1, i + 201, 'viewer'), None))
        if i != 59:
            term = f.emit(c.Entry('terminal', 'v0', 1, None, ()), d)
            f.emit(c.ReportFailure(0, i, 'send', 'terminal', term), d)
    assigned = []
    for i in range(34):
        b = binding(2 * i, 'tick' if i == 0 else 'view.v0' if i == 33 else track(i), i + 1)
        assigned.append(b)
        f.emit(control(b, 0, 'publish' if i == 33 else 'add', 'allocate', c.Order(T - 50000, 1 + i, 'viewer')))
        f.emit(control(b, 0, 'ok', 'response', c.Order(T - 10000, 51 + i, 'viewer')))
    for side in ('client', 'relay'):
        f.emit(c.SessionReadback(SESSION, side, 100, 100, *[16384] * 4, 0, 33, 1, binding_digest(assigned)), T - 1)
    cert = {}
    for name in ('pins', 'safety', 'tasks', 'clock', 'priority', 'socket', 'resource', 'capture', 'generation', 'terminal', 'isolation', 'control', 'transport', 'link'):
        cert[name] = {f.emit(c.Entry('observe', 'v0', 1, None, ()), d + 1)}
    fields = ('transport_disposal', 'terminal_fence', 'socket_fence', 'proxy_drain', 'producer_close', 'child_joins', 'releases')
    for name in fields:
        cert[name] = set()
    for direction, classes in (('relay_to_viewer', ('tick', 'visual')), ('viewer_to_relay', ('report',))):
        cuts = []
        totals = defaultdict(int)
        rows = defaultdict(list)
        jobs = [e.record for e in f.rows if isinstance(e.record, c.Scheduled) and e.record.schedule.key.media in classes]
        jobs.sort(key=lambda j: j.schedule.scheduled_us)
        n = 0
        for job in jobs:
            k = job.schedule.key
            if k.media == 'visual' and case == 'lost_offer':
                continue
            b = assigned[k.tier if k.tier else 33 if k.media == 'report' else 0]
            w = c.PhysicalKey(k, b, 1, c.Location(k.index, 0) if k.tier else c.Location(0, k.index))
            n += 1
            ref = f.emit(c.RangeDelta(w, c.Order(job.schedule.scheduled_us + 5, n, 'transport'), None, 0, job.app_B, 'offer', None))
            totals[k.media] += job.app_B
            rows[k.media].append(f.rows[ref.seq - 1])
        for media in classes:
            if case == 'duplicate_D' and media == 'visual':
                cuts.append(cuts[0])
                continue
            if case == 'wrong_D':
                media = {'report': 'visual', 'visual': 'report'}.get(media, media)
            cuts.append(f.emit(c.DCut(SESSION, direction, media, d, 'sequenced_deltas', n, inventory(rows[media]), totals[media], 0, totals[media], 0, 0, ()), d + 1))
        if case == 'extra' and direction == 'viewer_to_relay':
            cuts.append(cuts[0])
        refs = []
        for name in fields:
            if name == "transport_disposal":
                from i2.capture.integrate import disposal_digest
                source = c.Ref("fixture", 1)
                pin = disposal_digest(SESSION, direction, source, d+2, inventory([]))
                r = f.emit(c.Sample("resource", d+2, 1, True, pin, source), d+2)
            else:
                r = f.emit(c.Entry('terminal', 'v0', 1, None, ()), d + 2)
            refs.append(r)
            cert[name].add(r)
        settled = f.emit(c.Settlement(SESSION, direction, tuple(cuts), inventory([]), *refs, 0, 0, 0, 0, 0), d + 4)
        if direction == 'relay_to_viewer':
            other = settled
        for h in ('deadline', 'O', 'D'):
            early = case == 'wrong_terminal' and direction == 'viewer_to_relay'
            term = f.emit(c.Entry('terminal', 'relay', 1, None, ()), T + 10) if early else None
            endpoint = 'v0' if direction == 'relay_to_viewer' else 'relay'
            f.emit(c.Coverage(SESSION, endpoint, h, T, T + 11 if early else d, 0, 0, inventory([]), inventory([]), inventory([]), term, other if early else None, True, True, early), d + 6)
    for direction in ('up', 'down'):
        for act, dt in (('input', 0), ('debit', 0), ('send', 10000)):
            f.emit(c.Datagram(c.Profile.PRESSURE, 'media', direction, 1, act, 500, 0, 0, None, None, None, 2*len(f.rows)+2), T + dt)
        f.emit(c.Timer(c.Profile.PRESSURE, 'media', direction, 'wake', 'active', T, T, None, 0, 2*len(f.rows)+2,
                       c.PollTiming(2*len(f.rows)+1, T-1, T-1, 1, 'expired')), T)
    bins = []
    for j in range(100):
        at = T + 2000000 + j * 10000
        from .test_meter import bound_sample
        item = bound_sample(f, at, ((at + 1, 'cc'),) if j < 50 else ())
        sample = f.rows[-1].record
        if case == 'duplicate_sample' and j == 7:
            f.emit(sample, at + 1)
        bins.append(item)
    for kind in ('tick', 'report'):
        rev = kind == 'report'
        index = 59 if rev else 180
        b = assigned[33 if rev else 0]
        w = c.PhysicalKey(schedule(kind, index).key, b, 1, c.Location(0, index))
        at = T + (1999990 if rev else 2000001)
        first = replace(w, logical=replace(w.logical, index=0), location=c.Location(0, 0))
        f.emit(c.Poll(first, "Open", 7, c.Order(T, 1, "transport"), T, 0, 0, 0, "acquired", False, 0), T)
        order = c.Order(at, 601, 'transport')
        poll = f.emit(c.Poll(w, 'Application', 7, order, at, 0, 32, 0, 'pending', False, 0), at)
        if rev and case in ('reset', 'reset_clipped'):
            f.emit(c.Poll(w, 'Reset', 7, c.Order(at + 1, 602, 'transport'), at + 1, 0, 0, 0, 'reset', False, 0), at + 1)
        end = at + 1 if case == 'reset_clipped' else T + 3000001
        f.emit(c.WriterExposure(SESSION, b.data_direction, kind, at, end, True, True, poll, 0, True), end)
    inp = Inputs(f.attempt, f.time, ('fixture',), frames, {0: (7,) * 120}, certified=cert, bins=tuple(bins), telemetry=(2, 3))
    out = replay(inp, {'fixture': f.journal()})
    row = out.recommend(EntryFacts('yes'), {scope(): 'absent'}, role='review')[scope()]
    return (out, row)
