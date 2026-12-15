"""One synthetic series per case, real supervisor forks and W4 owner."""
from contextlib import contextmanager, ExitStack
from dataclasses import asdict, dataclass
import os
from pathlib import Path
import time
from unittest.mock import patch

from i1.common import decode, digest, encode, now, require
from i1.launch import immutable, load
from i2 import cursor, order, pins, plan, schema as c
from i2.capture.storage import Storage, Remaining
from i2.entry import authority, decision, live, records, release, series, supervisor
from i2.link import protocol, suite
from i2.tests.entry import support

from .__main__ import TESTS

A, B, PRESSURE, CONCURRENT = order.MEDIA_READINESS[:4]
COMPARISON = order.comparison()[0].slot
HERE = Path(__file__).resolve().parent
GOLD = Path("/home/yjlee/Skew_offsync/runs/i2_ready/w8fix_golden/canonical")


def handoff(root, profile, proxy):
    """Synthetic input in i2.link.suite.handoff format, with a real protocol pin."""
    if profile is None:
        return None
    udp = root/"udp"
    udp.mkdir()
    pin = digest(encode(protocol.protocol(profile, proxy, HERE/"test_joined.py", HERE/"driver.py")))
    slot = c.Slot(c.Fixture.UDP, None, profile, None, None)
    attempt = c.Attempt(slot, 1, "12345678abcdef00", "d"*64)
    grant = suite.Grant(udp, attempt, pin, "b"*64, None, now())
    service = next(s for s in c.SERVICES if s.profile == profile)
    return encode(dict(version="mv.i2.handoff.2", binding=grant.binding(), service=service.as_dict(),
                       outcome="1"*64, review="e"*64, event=grant.event(None, "handoff", "1"*64)))


def reserve(root, slot, run, epoch, build):
    if slot != COMPARISON:
        root.mkdir()
        (root/"attempts").mkdir()
        return support.authorize(root, slot=slot, run=run), None
    # Real cursor reservation and paired history, isolated from live series.
    s = cursor.Series(str(root), "1"*64, build, "3"*64, digest(encode(order.document())))
    owner = cursor.Cursor(s)
    owner.initialize()
    auth = authority.Authorization("comparison_step", s.stable_id, slot.stable_id, 1, build,
                                   "4"*64, "offline", now(), epoch+45_000_000)
    sha = authority.record(root, auth)
    p = cursor.Permission(s.stable_id, s.stable_id, slot.stable_id, 1, run, epoch, auth.review_sha256, False)
    with owner._locked() as state:
        state.reserve(p, s.stable_id)
        authority.consume(root, sha, action=auth.action, target=auth.target, attempt=1,
                          series_id=s.stable_id, inputs_sha256=build,
                          intent=lambda *_: cursor.append_pair(root/"history", b"P "+p.dumps()))
        (root/"attempts"/run).mkdir(mode=0o700)
    return sha, owner


def wait_for(predicate, limit):
    while not predicate():
        require(now() < limit, "injection deadline")
        time.sleep(.0005)


@contextmanager
def faults(case, path):
    """Place only the named fault. All production readers and writers still run."""
    with ExitStack() as stack:
        def replace(obj, name, fn):
            stack.enter_context(patch.object(obj, name, fn))

        if case == "late":
            original = release.acknowledgement

            def delayed(folder, doc):
                raw = original(folder, doc)
                if raw and doc["role"] == "v0":
                    deadline = load(path/"v0.ready")["t0"]-1_150_000
                    time.sleep(max(0, deadline+1-now())/1_000_000)
                return raw
            replace(release, "acknowledgement", delayed)
        if case == "safety":
            original = release.Interlock.handoff_intact

            def last_read(lock):
                ok = original(lock)
                if lock.staged.exists() and not lock.release.exists():
                    # Trigger the independent guard sampler inside the final read.
                    (path/"joined.stop").touch(exist_ok=False)
                    wait_for(lambda: (path/"safety-stop.json").exists(), lock.deadlines.publish_to)
                return ok
            read = supervisor.Gauge.read

            def unsafe(gauge):
                values = read(gauge)
                if (path/"joined.stop").exists():
                    values["loss"] = True
                return values
            replace(release.Interlock, "handoff_intact", last_read)
            replace(supervisor.Gauge, "read", unsafe)
        if case == "recorder":
            original = release.Interlock.commit

            def commit(lock, expected, alive, journal, precheck, extend=None):
                def quota():
                    require(not journal.put(now(), "injection", "launcher", data="x"*4096),
                            "oversize launcher row accepted")
                    return precheck()
                return original(lock, expected, alive, journal, quota, extend)
            replace(release.Interlock, "commit", commit)
        if case == "unstarted":
            original = supervisor.Launcher.spawn

            def spawn(launcher, role):
                if role == "v0":
                    raise ValueError("readiness")
                return original(launcher, role)
            replace(supervisor.Launcher, "spawn", spawn)
        yield


@dataclass
class Run:
    path: Path
    attempt: c.Attempt
    d: object
    audit: object
    end: dict
    document: bytes | None
    owner: Storage
    auth: str
    cursor: cursor.Cursor | None
    generation: int

    @property
    def root(self):
        return self.path.parent.parent

    @property
    def ctx(self):
        return plan.Context(self.attempt.slot, self.attempt.run, self.d.B, self.path)

    def export(self):
        journal = records.write(self.attempt, self.path, self.root,
                                authorization=self.auth, facts=self.audit.facts)
        reopened = records.read(self.attempt, self.path, journal.seal_sha256)
        require(reopened == journal, "entry journal replay")
        return reopened


def run(folder, case, slot):
    bins = load(folder.parent/"binaries.json")
    folder.mkdir()
    root = folder/"series"
    run_id = os.urandom(8).hex()
    generation = int(run_id, 16) % (1 << 61) + 1
    path = root/"attempts"/run_id

    def command(role):
        name = "i2_proxy" if role == "proxy" else "i1_role"
        return [bins[name], "--ignored", "--exact", TESTS[name], "--", case, str(generation)]

    build = digest(encode({k: protocol.file_sha(Path(v)) for k, v in bins.items()}))
    design = digest(encode(pins.inputs()))
    admission = live.admit(slot)
    live.archive_bound(slot)
    store = Storage()
    store.quota(Remaining(), *support.host())
    quota = series.release_check(store, store.remaining, support.host)

    def precheck():
        if case == "role_first":
            (path/"joined.quota").touch(exist_ok=False)
            # Both native outputs are under test. The synchronous decision
            # precedes i1_role/main.rs's gauge poll. An extension after the
            # decision can end that gauge before it publishes the marker.
            wait_for(lambda: (path/decision.BASENAME).stat().st_size and (path/"v0.loss").is_file(),
                     now()+250_000)
        return quota()

    def prepare(ctx, number):
        return plan.prepare(ctx, number, design, build, ["joined", case])

    epoch = now()+1_000_000
    auth, owner = reserve(root, slot, run_id, epoch, build)
    document = handoff(root, slot.profile, Path(bins["i2_proxy"]))
    with faults(case, path):
        attempt, d, audit, end = live.attempt(
            path, slot, 1, run_id, prepare=prepare, command=command, series_root=root,
            material=lambda: os.memfd_create("joined-empty"), ports=(), precheck=precheck,
            storage=store, authorization=auth, handoff=document, B=epoch, reserved=owner is not None,
            admission=lambda _: admission)
    immutable(folder/"audit.json", dict(facts=asdict(audit.facts), issues=audit.issues.rows,
              cause=audit.cause, exits=audit.exits, pending=store.pending, inventory=store.inventory.hexdigest()))
    return Run(path, attempt, d, audit, end, document, store, auth, owner, generation)
