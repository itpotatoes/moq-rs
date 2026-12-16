"""Synthetic inputs for W8 tests. Temporary roots only, never a real series."""
from pathlib import Path
from types import MappingProxyType
import sys
from tempfile import mkdtemp

from i1.common import digest, encode
from i2 import order, plan, schema as c

PARTICIPANT = Path(__file__).resolve().with_name("participant.py")
RUN = "00000000000000a1"
LIFE = order.MEDIA_READINESS[0]
PRESSURE = order.MEDIA_READINESS[2]
FULL = order.MEDIA_READINESS[3]
SUB = order.MEDIA_READINESS[4]


class Clock:
    """Fake monotonic µs clock for in-process interlock tests."""
    def __init__(self, t):
        self.t = t

    def __call__(self):
        return self.t


def root():
    """A canonical temporary series root under TMPDIR. Never a real series."""
    path = Path(mkdtemp(prefix="w8-")).resolve()
    return path


def gauge(path, **kwargs):
    """A standalone guard fixture with the test runner as its pinned parent."""
    import os
    from i2.entry import supervisor
    result = supervisor.Gauge(path, **kwargs)
    result.owner = supervisor.identity(os.getppid())
    return result


def safety_row(at):
    return dict(actual_us=at, end_us=at, skipped=0, available_B=100, free_B=1<<30, output_B=3,
                owner=[2, 1], roster={"guard": [1, 1], "owner": [2, 1]},
                processes={"guard": dict(pid=1, start=1, threads=1, cpu_us=1, peak_B=4, rss_B=4),
                           "owner": dict(pid=2, start=1, threads=1, cpu_us=7, peak_B=6, rss_B=5)},
                load_milli=0, tasks=0, task_peak=0, queue_peak_B=0, loss=False)


def safety_bins(path, start, end):
    """Complete synthetic W4 grid for primary-audit unit fixtures."""
    with (path/"guard.samples").open("xb") as f:
        for t in range(start, end+1, 100_000):
            row = safety_row(t)
            sample = c.Sample("safety", t, None, True, digest(encode(row)), None)
            f.write(encode([sample.as_dict(), row]))


def empty_journal(directory, role, run, reserved, at):
    """Storage-only fixture from moq-transport/src/i1/record.rs. No schedule proof."""
    from i1.launch import immutable
    from i1.records import CAP
    ident = ["mv.i2.native.1", run, role]
    seal = dict(id=ident, balances={}, chain=digest(encode(ident)), cap=CAP[role], shards=0, shard=65536, queue=32768,
                slot_B=1792, last=0, lost=0, first_loss=None, earliest_loss_us=None, status="closed",
                attempted={}, persisted={}, high=0, through=at, error=None, bytes_high=0, queued_B=0,
                drained_B=0, encoded_B=0, reserved_B=reserved)
    (directory/role).mkdir(exist_ok=True)
    sha = immutable(directory/role/"seal", [seal, digest(encode(seal))])
    immutable(directory/(role+".completion"), dict(version="mv.i2.completion.1", run=run, role=role,
              at=at, seal_sha256=sha, reserved_B=reserved, encoded_B=0))


def generated(role, n, t0):
    # V/integrated::Generation counts source pictures + ticks or viewer reports.
    if role == "shared" or role == "relay" and n == 120:
        return dict(generated=4*n, through_us=t0+(3*n-1)*1_000_000//90)
    if role.startswith("v"):
        return dict(generated=n, through_us=t0+(n-1)*1_000_000//30)
    return dict(generated=0)


def synthetic(behavior=None, series_root="/nonexistent"):
    """prepare(ctx, number) with per-role inert behaviour embedded in each projection."""
    behavior = behavior or {}

    def prepare(ctx, number):
        docs = {}
        for role in plan.topology(ctx.slot):
            docs[role+".json"] = encode(dict(role=role, run=ctx.run, slot=ctx.slot.dumps().decode(),
                                             behavior=behavior.get(role, {}), series_root=str(series_root)))
        docs.update({"opportunities.json": encode({"run": ctx.run}), "truth.json": encode({"run": ctx.run})})
        docs["master.json"] = encode(dict(run=ctx.run, slot_id=ctx.slot.stable_id, number=number,
                                          timeline=ctx.timeline.as_dict(),
                                          hashes={name: digest(raw) for name, raw in docs.items()}))
        attempt = c.Attempt(ctx.slot, number, ctx.run, digest(docs["master.json"]))
        return plan.Prepared(ctx, attempt, MappingProxyType(docs))
    return prepare


def _storage():
    from i2.capture.storage import Storage
    return Storage


class Ledger(_storage()):
    """A W4 Storage whose quota, capacity, release and archive accounting are
    real but whose native reservations and extensions are recorded instead of
    charged, so that a test precheck need not promote it to the media stage.
    The real W4 Storage is exercised in test_budget. Test bindings only."""
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.reserved, self.quotas, self.extended = [], [], []

    def reserve_native(self, artifact, n):
        self.reserved.append((artifact, n))
        if self.remaining is not None:
            super().reserve_native(artifact, n)

    def extend_native(self, artifact, n):
        self.extended.append((artifact, n))
        if self.stage == "setup":
            self.quota(self.remaining, *host(), release=True)
        super().extend_native(artifact, n)

    def quota(self, remaining, free, available, rss, *, release=False, allocated_B=0):
        self.quotas.append((remaining, release))
        return super().quota(remaining, free, available, rss, release=release, allocated_B=allocated_B)


def shares(slot):
    """Test-only admission with a required extension: every media role has a
    1 MiB setup budget and a 2 MiB media share. Use live.admit for the
    RECORD 8 defaults."""
    from i2.entry.supervisor import MEDIA
    from i2.capture.storage import Caps
    roles = [r for r in plan.topology(slot) if r in MEDIA]
    native = {r: dict(rows=1, setup_rows=1, bound_B=1 << 20, budget_B=1 << 20, media_B=2 << 20) for r in roles}
    return dict(native=native, other={}, total_B=(2 << 20)*len(roles), cap_B=Caps().media, headroom_B=0)


def insufficient_setup():
    """Exercise real admission with S below the shaped fixed charges."""
    from unittest import mock
    from i2.entry import live
    return mock.patch.object(live, "Caps", return_value=live.Caps(setup=128 << 20))


def admitting(admission):
    """Test-only: `live.admit` replaced for a runner call (the runner has no admission seam)."""
    from unittest import mock
    from i2.entry import live
    return mock.patch.object(live, "admit", admission)


def host():
    """Synthetic host evidence with ample capacity (free, available, rss)."""
    return 10**15, 8 << 30, 1 << 30


def authorize(series, number=1, action=None, target=None, slot=None, run=RUN):
    """Record and spend one synthetic action-specific authorization in a
    temporary series root, naming `slot`'s readiness row (default lifecycle A)
    or, for a comparison slot, its stable ID, and record the start it opens
    for `run`, as the ladder or the W1 cursor would before a bootstrap: the
    ladder's open begin row, or the history's pending Permission. These are
    raw fixture records for supervisor-level tests; the ladder's own replay
    is exercised in test_readiness. Returns the authorization digest."""
    from i2 import cursor
    from i2.entry import authority, readiness
    slot = slot or LIFE
    if target is None:
        rows = [r.number for r in readiness.ROWS if r.kind == "media" and r.slot == slot]
        target = f"row-{rows[0]}" if rows else slot.stable_id
    action = action or ("readiness_row" if target.startswith("row-") else "comparison_step")
    issued = len(list((series/"authority").glob("*.json"))) if (series/"authority").is_dir() else 0
    a = authority.Authorization(action, "aa"*32, target, number, "ee"*32, "bb"*32, "student", issued, 2**63)
    sha = authority.record(series, a)
    authority.consume(series, sha, action=action, target=target, attempt=number, series_id="aa"*32,
                      inputs_sha256="ee"*32)
    if action == "readiness_row":
        ledger = series/"readiness"/"ledger"
        ledger.parent.mkdir(mode=0o700, exist_ok=True)
        if not ledger.exists():
            ledger.write_bytes(encode(dict(version=getattr(readiness, "VERSION", "mv.i2.readiness.1"),
                                           series="aa"*32)))
        with ledger.open("ab") as f:
            f.write(encode(dict(kind="begin", row=int(target[4:]), start=number, run=run, authorization=sha,
                                review="bb"*32, inputs="ee"*32, at=0)))
    elif action == "comparison_step":
        history = series/"history"
        if not history.exists():
            history.write_bytes(cursor.Series(str(series), "11"*32, "22"*32, "33"*32,
                                              digest(encode(order.document()))).dumps())
        p = cursor.Permission("aa"*32, "00"*32, target, number, run, 1, "bb"*32, False)
        with history.open("ab") as f:
            f.write(b"P "+p.dumps())
    return sha


def bound(series, number=1, slot=None, **kw):
    """Keyword arguments binding a fresh test attempt to a spent authorization
    and a reservation ledger. Arguments a revision of live.attempt does not
    accept are left out, so the same test runs against the pre-fix revision."""
    import inspect
    from i2.entry import live
    accepted = inspect.signature(live.attempt).parameters
    from i2.capture.storage import Remaining
    ledger = Ledger()
    ledger.quota(Remaining(), *host())
    out = dict(storage=ledger, authorization=authorize(series, number, slot=slot))
    out.update(kw)
    return {k: v for k, v in out.items() if k in accepted}


def measured(*args, **kw):
    """Use this same storage instance for the release readback and native charges."""
    from i2.entry.series import release_check
    out = bound(*args, **kw)
    store = out["storage"]
    return dict(out, precheck=release_check(store, store.remaining, host))


def command(role):
    return [sys.executable, "-I", "-B", str(PARTICIPANT)]


def quota():
    return dict(checked=True)


def handoff(profile, outcome="1", suite_try=1, review="e", **changes):
    """A complete synthetic W6 `mv.i2.handoff.2` document of `profile`, in the
    shape `i2.link.suite.handoff` writes and `i2_proxy` accepts (temporary
    roots only; no suite ran). `changes` replace top-level fields."""
    profile = c.Profile(str(profile))
    protocol = "f"*64
    binding = dict(root="/nonexistent/udp", attempt=dict(run="0"*16), protocol=protocol, permission="a"*64,
                   previous=None, start=1, deadline=45_000_001, preflight=[])
    doc = dict(version="mv.i2.handoff.2", binding=binding, outcome=outcome*64, review=review*64,
               service=next(x.as_dict() for x in c.SERVICES if x.profile == profile),
               event=c.Suite(profile, suite_try, None, "handoff", protocol, outcome*64).as_dict())
    doc.update(changes)
    return encode(doc)



INPUTS = "ee"*32
EVIDENCE = "12"*32
PROTOCOL = "f"*64


def series():
    """A canonical temporary W1 series root with its cursor initialized."""
    from i2 import cursor
    tmp = root()
    s = cursor.Series(str(tmp/"series"), "11"*32, "22"*32, "33"*32, digest(encode(order.document())))
    cursor.Cursor(s).initialize()
    return tmp, Path(s.root), s


class Grants:
    """Synthetic action-specific authorizations for one series (temp roots only)."""
    def __init__(self, path, series_id):
        self.path, self.series_id, self.n = path, series_id, 0

    def __call__(self, action, target, attempt=1, inputs=INPUTS):
        from i2.entry import authority
        self.n += 1
        return authority.record(self.path, authority.Authorization(
            action, self.series_id, target, attempt, inputs, f"{self.n:064x}", "student", 0, 2**63))


class Replayed:
    """A W5 replay stand-in for a readiness media start: the reducer's own
    recommendation over the given checks and exercises (no raw journals)."""
    def __init__(self, attempt, checks=None, required=(), completed=()):
        from types import SimpleNamespace
        self.trace = SimpleNamespace(attempt=attempt)
        self.checks, self.required, self.completed = checks or {}, required, completed

    def recommend(self, facts, endpoints, role=None, **options):
        from i2.validity import reduce_attempt
        return reduce_attempt(self.trace.attempt, facts, self.checks, endpoints, required=self.required,
                              completed=self.completed)


def entered(run, elapsed=30_000_000, media_us=1_000_000, **kw):
    """The ledger outcome of an intact entered media start awaiting W5 and review."""
    from dataclasses import asdict
    from i2.entry import readiness
    from i2.validity import EntryFacts
    doc = dict(status="pending", entry="yes", elapsed_us=elapsed, pending=list(readiness.REVIEW_ITEMS),
               carried=[], evidence_sha256=EVIDENCE, run=run, failure=None,
               facts=asdict(EntryFacts("yes", False, False, False, True)), media_us=media_us, export=None)
    doc.update(kw)
    return doc


def usage(native_B=0, media_B=1 << 30, roles=("relay", "shared", "v0", "v1", "v2")):
    """A rows 9-12 native storage record (RECORD 6 decision 3)."""
    over = 2*native_B > media_B
    return dict(roles={r: dict(media_B=media_B, native_B=native_B, over=over) for r in roles}, over=over)


def withheld(run, status="retry", **kw):
    """The ledger outcome of an ordinary withheld setup failure."""
    from dataclasses import asdict
    from i2.validity import EntryFacts
    doc = dict(status=status, entry="no", elapsed_us=19_000_000, pending=[], carried=[], evidence_sha256=EVIDENCE,
               run=run, failure=None, facts=asdict(EntryFacts("no", True, True, True, True)), media_us=0,
               export=None)
    doc.update(kw)
    return doc


def stage_verifier(row, fault=None, pending=False):
    """W6 stage verifier stand-in: a stage armed just after its own intent."""
    from i2.entry import readiness
    from i2.link import protocol, verify
    from i2.link.replay import Trace
    profile = readiness.ROWS[row-1].slot.profile

    def verify_one(path, attempt, stage, pin, hashes):
        i = protocol.STAGES.index(stage)
        at = verify.read(path.parent/(stage+".intent"))["at"]+1
        trace = Trace(protocol.settings(profile, stage, 1), at)
        trace.end = trace.start
        if fault == stage:
            trace.faults.append("synthetic fault")
        if pending:
            trace.pending.append("timer exercise")
        return verify.Stage(trace, {}, (i+1,), f"{row}{stage}{path.parent.name}", at, at)
    return verify_one


def capture(stage, path, deadline):
    """An inert stage capture: one file, no process, no socket."""
    (path/"data").write_bytes(stage.encode())


class Builder:
    """Drive one ladder through public operations only (temp roots, fake W6
    stage verification, W5 stand-ins); never a real series."""
    def __init__(self, path, series_id, clock=None):
        from i2.entry import readiness
        self.path, self.series_id = path, series_id
        self.grant = Grants(path, series_id)
        self.ladder = readiness.Ladder(path, series_id)
        self.t = iter(range(1_000_000, 10**12, 1000)) if clock is None else None
        self.clock = clock or (lambda: next(self.t))
        self.runs = 0

    def run(self):
        self.runs += 1
        return f"{self.runs:016x}"

    def offline(self, *rows, status="pass", pending=()):
        for row in rows:
            n = len(self.ladder.ledger().reviews.get(row, ()))+1
            self.ladder.review(row, self.grant("readiness_review", f"row-{row}", n), INPUTS, EVIDENCE, status,
                               pending, clock=self.clock)

    def start(self, row, start=1, inputs=INPUTS, run=None):
        from i2.entry import readiness
        action = "udp_suite" if readiness.ROWS[row-1].kind == "udp" else "readiness_row"
        run = run or self.run()
        self.ladder.begin(row, start, self.grant(action, f"row-{row}", start, inputs), inputs, run, self.clock)
        return run

    def media(self, row, outcome=None, start=1, review=True, **replay):
        run = self.start(row, start)
        state = self.ladder.settle(row, start, outcome(run) if callable(outcome) else outcome or entered(
            run, **({"storage": usage()} if row in (9, 10, 11, 12) else {})), self.clock)
        if review and state["next"] == ("review", row):
            state = self.assess(row, **replay)
        return state

    def assess(self, row, checks=None, required=(), completed=(), endpoints=None):
        from i2 import schema as c
        from i2.entry import readiness
        from i2.validity import scope
        last = self.ladder.ledger().results[row][-1]
        att = c.Attempt(readiness.ROWS[row-1].slot, last["start"], last["run"], "cd"*32)
        from unittest.mock import patch
        directory = self.ladder.path/f"row-{row}"/last["run"]
        directory.mkdir(parents=True, exist_ok=True)
        if att.slot.fixture == c.Fixture.LIFE_B:
            import os
            from i2.entry import channels, decision
            # W8 inventory replays the launcher even with a synthetic W5 join.
            with channels.barrier(plan.Context(att.slot, att.run, 1, directory)) as pair:
                log = decision.LauncherLog(directory/"launcher", att.run)
                for role, socket in pair.items():
                    log.put(1, "spawn", "launcher", role=role, barrier_inode=os.fstat(socket.fileno()).st_ino)
                log.close(2, {})
        with patch("i2.entry.review.verify", synthetic_review):
            return self.ladder.assess(row, self.grant("readiness_review", f"row-{row}", last["start"]), INPUTS,
                                      Replayed(att, checks, required, completed), endpoints or {scope(): "valid"},
                                      self.clock)

    def suite(self, row, start=1, fault=None, pending=False, safe=lambda: True, capture=capture, **kw):
        from unittest.mock import patch
        from i2.link import suite as w6
        from i2.tests.link.fixtures import mock_platform
        run = self.run()
        with patch.object(w6, "verify_stage", side_effect=stage_verifier(row, fault, pending)):
            return self.ladder.suite(row, start, self.grant("udp_suite", f"row-{row}", start), INPUTS, run,
                                     protocol=PROTOCOL, capture=capture, safe=safe, ports=(),
                                     platform=kw.pop("platform", mock_platform), clock=self.clock, **kw)

    def handoff(self, row):
        from unittest.mock import patch
        from i2.link import suite as w6
        last = self.ladder.ledger().results[row][-1]
        with patch.object(w6, "verify_stage", side_effect=stage_verifier(row)):
            return self.ladder.handoff(row, self.grant("readiness_review", f"row-{row}", last["start"]), INPUTS,
                                       protocol=PROTOCOL, clock=self.clock)

    def through(self, last, first=1):
        """Every row from `first` up to and including `last`, each passing."""
        from i2.entry import readiness
        for row in readiness.ROWS[first-1:last]:
            n = row.number
            if row.kind == "offline":
                self.offline(n)
            elif row.kind == "media":
                self.media(n)
            else:
                self.suite(n)
                self.handoff(n)
        return self.ladder.state()

    def adopt(self, inputs=None):
        """Record the adoption of a frozen inventory on a submitted ladder."""
        freeze = self.path/"freeze"
        freeze.mkdir(exist_ok=True)
        data = encode(dict(fixture="ladder-transitions", reviewed=INPUTS))
        (freeze/"inventory.json").write_bytes(data)
        inputs = inputs or digest(data)
        return self.ladder.adopt(self.grant("readiness_review", "adoption", 1, inputs), inputs, self.clock), inputs


def synthetic_review(path, root, attempt, facts, entry_sha, authorization, evidence, endpoints, **kw):
    """Stand-in for the W4 join only. Exercise actual sealed W5 persistence and reducer."""
    from i2.entry import review, coverage, timeline
    slot = attempt.slot
    d = timeline.deadlines(slot, kw.get("epoch") or 1)
    elapsed = getattr(evidence, "elapsed", d.duration)
    terminal = getattr(evidence, "terminal", None)
    span = coverage.Span((), elapsed, bool(terminal))
    outcomes = getattr(evidence, "outcomes", ())
    required = {k: k in evidence.completed for k in evidence.required}
    return review.Verified(tuple(evidence.checks.values()), (), required, outcomes, span, terminal, {}, {})


def synthetic_inventory():
    """Replace only the external freeze producer in ladder transition tests."""
    import unittest
    from unittest.mock import patch
    from i2.entry import freeze

    def regenerate(path, expected):
        binary = Path(command("relay")[0]).resolve()
        return dict(executables={"i1_role": dict(path=str(binary), sha256=freeze._file(binary))}, reviews={})

    unittest.enterModuleContext(patch.object(freeze, "revalidate", regenerate))
