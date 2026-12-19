"""Production bootstrap for one media attempt: guard, launcher, independent audit.

The caller supplies the authorized slot, try and fresh run, the series root
holding the spent authorization, and the attempt's W4 storage ledger. Before
any directory or process exists the bootstrap proves the authorized
reservation, admits the attempt's native budget under the Q13 media cap and
reserves every media role's native journal through W4. B is fixed here, before
any spawn, and t0 = B + 20 s. Preparation runs inside the sampled worker before
participant spawn. The audit recomputes the deterministic manifest in a bounded child and
reads only primary evidence. No retry is scheduled here.
"""
from fractions import Fraction
from functools import lru_cache
from math import ceil
import os
import select
import signal
import sys

from i1.common import decode, digest, encode, integer, now, require
from i1 import guard as inherited
from i1.launch import immutable
from i2 import plan, schema as c
from i1.schema import LIMITS as LIMITS_I1
from i2.capture.storage import LIMITS, MIB, RESERVE, SHARD, WIDTH, Caps
from . import authority, ledger, setup, supervisor
from .release import Interlock, sessions
from .timeline import LEAD_US, READY_US, SAMPLE_US, deadlines

TRANSPORT_US = LIMITS_I1["transport_sample_us"]   # I1/W1 10 ms transport grid

MARGIN_US = 250_000       # guard and sampler armed before B
COMPARISON_LEAD_US = MARGIN_US + 60_000_000  # RECORD 14, post-spend allowance for comparison only
TLS_TIMEOUT_S = 3         # i1/lite.py:353 passes the same A6 timeout
EXPORT_ROW_B = 2048       # W8 derivative rows (records.py) stay inside the 2,048 B native slot
RECOMPUTE_US = READY_US   # the preparation budget a worker has before the ready deadline
# RECORD 6 (student, 2026-12-15): no reservation margin. Native reservations are
# shares of what the Q13 caps leave after every other counted item.
BLOCK_B = 4096            # W4 Storage(block=4096): a charge bills its payload rounded up
                          # to a block (at least one) and one block for its ledger row
PROJECTION_B = 65536      # plan.projection refuses a larger role document
MASTER_B = 65536          # allowance for the private master; enforced before spawn
RECORD_B = LIMITS_I1["roles_B"]    # the archive record, a control document
ARCHIVE = "archive"       # private input archive folder in the attempt directory


def ephemeral_tls():
    """The A6 helper exactly as i1/lite.py binds it (tracked A6 launch module)."""
    from i1.lite import a6
    old, _, _ = a6()
    return old.ephemeral_tls


def tls_material(directory, helper=None):
    """Relay session material as in i1/lite.py:351-356: a disposable memfd key
    and `loopback.pem` in the attempt directory. The launcher closes the fd
    after spawn; only the relay receives it."""
    def make():
        key = os.memfd_create("disposable-loopback")
        try:
            (helper or ephemeral_tls())(directory/"loopback.pem", key, TLS_TIMEOUT_S)
        except BaseException:
            os.close(key)
            raise
        return key
    return make


@lru_cache(maxsize=None)
def _counts(slot):
    """Planned workload of the slot from the frozen W1 plan (I1 table and phase)."""
    from collections import Counter
    from i1 import plan as original
    phase, _ = plan.workload(slot)
    items = plan.ledger(slot, original.read_table(), phase)
    kinds = Counter(o["kind"] for o in items["catalogue"])
    viewers = sum(r.startswith("v") for r in plan.topology(slot))
    return dict(visual=kinds["visual"], ticks=kinds["tick"], reports=len(items["reports"])//viewers,
                viewers=viewers)


def census_rows(slot, role, setup=False):
    """The W4 producer census (i2/capture/burst.py `census`) for one media role
    with its envelope counts replaced by the slot's planned visual objects,
    ticks, reports, viewers and sessions, and its socket sample term by the
    slot's own B..reap 100 ms grid. At the concurrent envelope this equals
    `burst.bounded()` row for row. With `setup`, the same census with no
    planned visual object, tick or report and its socket term over B..t0."""
    require(role in supervisor.MEDIA and role in plan.topology(slot), "media role")
    n = dict(_counts(slot), **(dict(visual=0, ticks=0, reports=0) if setup else {}))
    d = deadlines(slot, 0x10_0000_0000)
    samples = ceil(((d.t0 if setup else d.reap)-d.B)/SAMPLE_US)
    relay, viewer = role == "relay", role.startswith("v")
    s = sessions(slot, role)
    sending = n["viewers"] if relay else int(role == "shared")
    store = n["visual"]+n["ticks"]
    incoming = (store+1)*(relay or viewer)+n["viewers"]*relay
    streams = sending*(n["visual"]+1)+viewer
    jobs = sending*(n["visual"]+n["ticks"])+viewer*n["reports"]
    names = 3360*(role == "v0")+s*34
    census = dict(
        i2_branches=s*ceil(32768/6), i2_pending=s*ceil((store+n["reports"])/10), i2_tail=s*ceil(32768/6),
        i2_counters=s, i2_stats=s, writer_interval=s, i2_disposal=s, sub_charge=n["visual"]*relay,
        sub_fence=3360*relay, sub_task=s*(16384+c.Definitions().tasks_per_session), writer_charge=sending*n["visual"], poll_totals=jobs,
        sub_poll_span=streams, terminal=2*streams, sub_permission=n["visual"]*relay, abandon=jobs,
        read_terminal=3*incoming, input_span=incoming, sub_reset=n["visual"]*(role == "v0"),
        sub_wait=160*relay, retire=4*names, sub_tombstone=3360*(role == "v0"),
        Charge=relay*n["viewers"]*(n["visual"]+160), socket=s*(samples+2+4),
        generation_and_decision=s*64, admit_and_open=s*64, poll_and_permission=s*64,
        receive_and_validate=s*64, control=256, owners=s*128, shutdown=s*64+32)
    return sum(census.values())


def planned_rows(slot, role):
    """Planned rows of one media role's native journal over the attempt's outer
    time B..hard reap: the census wave plus the transport monitor's rows on its
    10 ms grid (moq-transport wiring/meter.rs `emit_sample`), per session and
    per grid slot from B through the hard reap: `i2_counters`, `i2_stats` and
    `writer_interval` always, and one `i2_pending` and one `i2_branches` chunk
    while traffic flows; plus the monitor's start and end rows. Further chunks
    of a slot under a stalled consumer are not bounded by the plan; they exceed
    the reservation and surface as the producer's sticky loss (Q14 ii)."""
    d = deadlines(slot, 0x10_0000_0000)
    grid = ceil((d.reap-d.B)/TRANSPORT_US)+1
    return census_rows(slot, role) + sessions(slot, role)*(5*grid+2)


def setup_rows(slot, role):
    """Planned rows of one media role from B to t0, the horizon of its
    pre-spawn setup budget (RECORD 6 decision 1): the census with no media
    object over B..t0 plus the monitor's five rows per session on every 10 ms
    slot from B through t0 and its start and end rows. A withheld role's
    teardown after t0 is not planned; past its budget it records a sticky
    reservation loss (Q14), never a silent truncation."""
    d = deadlines(slot, 0x10_0000_0000)
    grid = ceil((d.t0-d.B)/TRANSPORT_US)+1
    return census_rows(slot, role, setup=True) + sessions(slot, role)*(5*grid+2)


@lru_cache(maxsize=None)
def archive_bound(slot):
    """Bound of the private input subset one attempt retains (Q13): the
    prepared documents of `plan.prepare` and the archive record. The
    opportunity ledger and the private truth are measured exactly at the
    widest t0 a plan.Context admits (every planned integer at its most digits);
    `plan.projection` refuses a role document above PROJECTION_B; the master
    has MASTER_B. A preparation above the bound is refused before any spawn."""
    from i1 import plan as original
    phase, truth = plan.workload(slot)
    t0 = 2**64-1-45_000_000+LEAD_US
    opportunities = len(encode(plan.ledger(slot, original.read_table(), phase, t0)))
    return opportunities + len(encode(truth)) + PROJECTION_B*len(plan.topology(slot)) + MASTER_B + RECORD_B


def _floor_mib(x):
    return int(x//MIB)*MIB


def budget(slot):
    """Native reservations of one media attempt (RECORD 6, decisions 1 and 2).
    Pure: frozen plan and W4/W1 constants only, no measured value, no margin.

    Media share (decision 2): media_B[r] = floor_MiB(M_avail x N_r / sum N),
    N_r the planned rows of role r over B..hard reap. M_avail is what the media
    cap M leaves after the other Q13-counted items of the kind: the launcher,
    guard and (shaped) proxy category ceilings, the W4 seal reserve, the
    private input archive category ceiling, the W8 derivative export and the
    W4 ledger blocks of every charge.

    Setup share (decision 1): budget_B[r] = floor_MiB(S_avail x Nset_r / sum
    Nset), Nset_r the planned rows from B to t0. S_avail is what the setup cap
    S leaves after the same items, with the private input archive at its
    bounded retained subset. budget_B is charged within S before spawn and
    raised to media_B under the release barrier.

    bound_B is the planned-row bound at the full slot width (W4 `native`
    accounting: 1 MiB seal + rows x WIDTH + both shard ends), for reference."""
    caps = Caps()
    roles = [r for r in plan.topology(slot) if r in supervisor.MEDIA]
    d = deadlines(slot, 0x10_0000_0000)
    samples = ceil((d.reap-d.B)/SAMPLE_US)+1
    export = EXPORT_ROW_B*(samples+ceil(samples/32)+16+6*len(roles))
    files = len(plan.topology(slot))+4     # projections, opportunities, truth, master and the record
    # Per role the reservation row and an allowance for a later settlement
    # (W4 finish_native charges the ledger only), plus the durable WAL;
    # per archive file its payload rounding and its row.
    blocks = ledger.LIMIT+BLOCK_B*(3*len(roles)+2*files)
    common = dict(launcher=LIMITS["launcher"], guard=LIMITS["guard"],
                  proxy=LIMITS["proxy"] if "proxy" in plan.topology(slot) else 0,
                  seal=RESERVE, export=export)
    other = dict(common, private_archive=LIMITS["private_archive"], ledger=blocks+BLOCK_B*len(roles))
    setup_other = dict(common, private_archive=archive_bound(slot), ledger=blocks)
    rows = {r: planned_rows(slot, r) for r in roles}
    early = {r: setup_rows(slot, r) for r in roles}
    media_avail = caps.media-sum(other.values())
    setup_avail = caps.setup-sum(setup_other.values())
    native = {}
    for r in roles:
        bound = MIB + rows[r]*WIDTH + 2*WIDTH*ceil(rows[r]/SHARD)
        native[r] = dict(rows=rows[r], setup_rows=early[r], bound_B=bound,
                         media_B=_floor_mib(Fraction(max(media_avail, 0)*rows[r], sum(rows.values()))),
                         budget_B=_floor_mib(Fraction(max(setup_avail, 0)*early[r], sum(early.values()))))
    total = sum(x["media_B"] for x in native.values())+sum(other.values())
    setup_total = sum(x["budget_B"] for x in native.values())+sum(setup_other.values())
    return dict(native=native, other=other, setup_other=setup_other, media_avail_B=media_avail,
                setup_avail_B=setup_avail, total_B=total, cap_B=caps.media, headroom_B=caps.media-total,
                setup_total_B=setup_total, setup_cap_B=caps.setup, setup_headroom_B=caps.setup-setup_total)


def admit(slot):
    """Refuse an attempt whose setup budgets and other setup items exceed the
    setup cap S, or whose native shares and other Q13 items exceed the media
    attempt cap M. Callable before any spend; never widens a cap."""
    b = budget(slot)
    require(b["setup_avail_B"] > 0 and b["setup_total_B"] <= b["setup_cap_B"]
            and all(x["budget_B"] >= MIB for x in b["native"].values()),
            "setup budget exceeds the setup attempt cap")
    require(b["total_B"] <= b["cap_B"], "native budget exceeds the media attempt cap")
    require(all(x["media_B"] >= x["budget_B"] for x in b["native"].values()), "media share below the setup budget")
    return b


def reserve(storage, slot, run, admitted):
    """Charge each media role's setup budget through W4 `Storage.reserve_native`
    (within S) and return the `<role>.reserved` documents `Wired::bind` reads."""
    docs = {}
    for role, x in admitted["native"].items():
        storage.reserve_native(role, x["budget_B"])
        docs[role] = reserved_doc(role, run, x)
    return docs


def reserved_doc(role, run, x):
    """`<role>.reserved`: the setup budget, the media share it is extended to
    under the release barrier, the planned-row bound and the planned rows."""
    return dict(role=role, run=run, budget_B=x["budget_B"], media_B=x["media_B"], bound_B=x["bound_B"],
                rows=x["rows"])


def recompute(directory, prepare, ctx, number, clock=now):
    """Deterministic manifest recomputation in a bounded child that is always
    reaped and recorded (PY F16): a stalled preparation cannot block settlement.
    Returns the attempt and its prepared documents (the private input archive)."""
    r, w = os.pipe()
    sys.stdout.flush()
    sys.stderr.flush()
    pid = os.fork()
    if not pid:
        try:
            os.close(r)
            prepared = prepare(ctx, number)
            require(prepared.context == ctx and prepared.attempt.number == number, "prepared identity")
            raw = encode([prepared.attempt.dumps().decode(), {k: v.hex() for k, v in prepared.documents.items()}])
            while raw:
                raw = raw[os.write(w, raw):]
            os._exit(0)
        except BaseException:
            os._exit(125)
    os.close(w)
    chunks, killed, deadline = [], False, clock()+RECOMPUTE_US
    try:
        poll = select.poll()
        poll.register(r, select.POLLIN | select.POLLHUP)
        while True:
            left = deadline-clock()
            if left <= 0:
                os.kill(pid, signal.SIGKILL)
                killed = True
                break
            if poll.poll(max(1, min(50, left//1000))):
                data = os.read(r, 65536)
                if not data:
                    break
                chunks.append(data)
    finally:
        os.close(r)
        _, raw, _ = os.wait4(pid, 0)
        status = os.waitstatus_to_exitcode(raw)
        immutable(directory/"recompute.json", dict(pid=pid, status=status, killed=killed, at=clock()))
    require(status == 0 and not killed, "preparation recomputation")
    att, documents = decode(b"".join(chunks))
    return c.Attempt.loads(att.encode()), {k: bytes.fromhex(v) for k, v in documents.items()}


def _create(path):
    """W4 `append` writer: one new read-only file, fsynced."""
    def write(row, old, chunk):
        with path.open("xb") as f:
            f.write(chunk)
            f.flush()
            os.fchmod(f.fileno(), 0o400)
            os.fsync(f.fileno())
        return len(chunk)
    return write


def retain(directory, storage, documents, bound):
    """The private input archive (Q13, RECORD 6), written before the first connection, for every outcome: each prepared document under `archive/`,
    charged at its actual bytes as W4 `private_archive` within the bound the
    setup share reserved, and `archive.json` recording the retained subset.
    `documents` is None when the preparation could not be recomputed.
    Returns the record; a refused write or charge is recorded, never hidden."""
    files, status = [], "unprepared" if documents is None else "retained"
    try:
        if documents is not None:
            require(sum(map(len, documents.values()))+RECORD_B <= bound, "private archive bound")
            (directory/ARCHIVE).mkdir(mode=0o700)
            for name in sorted(documents):
                raw = documents[name]
                storage.append("private_archive", f"{ARCHIVE}/{name}", raw, write=_create(directory/ARCHIVE/name))
                files.append([name, len(raw), digest(raw)])
    except (OSError, ValueError):
        status = "refused"
    record = dict(run=directory.name, status=status, files=files, bytes=sum(f[1] for f in files), bound_B=bound,
                  ledger=storage.inventory.hexdigest())
    try:
        storage.append("private_archive", ARCHIVE+".json", encode(record), write=_create(directory/(ARCHIVE+".json")))
    except (OSError, ValueError):
        if not (directory/(ARCHIVE+".json")).exists():
            record["status"] = "refused"
            immutable(directory/(ARCHIVE+".json"), record)
    return record


def reservations_match(docs, slot, run, admission=None):
    """Pre-spend reservations (runner, series) name this run and exactly the
    admitted native budget of every media role of the slot."""
    admitted = (admission or admit)(slot)
    require(type(docs) is dict and set(docs) == set(admitted["native"]) and all(
        docs.get(r) == reserved_doc(r, run, x)
        for r, x in admitted["native"].items()), "native reservations")
    return docs


def attempt(directory, slot, number, run, *, prepare, command, series_root, precheck,
            material=None, ports=inherited.PORTS, clock=now, B=None, gauge=None, handoff=None,
            storage=None, authorization=None, reserved=False, reservations=None, admission=None):
    """Run one attempt. Returns (attempt, deadlines, audit, guard_end).

    `storage` is the attempt's W4 ledger; `reservations` are the native
    reservations the caller already charged to it before the spend (without
    them they are admitted and charged here, after the spend); `authorization`
    names the spent authorization (without it the unique unused matching spend
    is proved from the series root); `reserved` accepts the empty directory the
    W1 cursor has already created for this run (LD F11) instead of creating it.
    `material` defaults to the A6 ephemeral TLS binding; `handoff` is the
    qualified W6 handoff document a proxy topology requires. `admission` is a
    test-only replacement for `admit` (a small synthetic plan); no caller
    reachable from i2_run.py passes it."""
    integer(number, 1, 3)
    require(directory.name == run and directory.is_absolute(), "attempt path")
    if reserved:
        require(directory.is_dir() and not directory.is_symlink() and not any(directory.iterdir())
                and directory.stat().st_mode & 0o777 == 0o700, "reserved attempt directory")
    else:
        require(not directory.exists(), "fresh attempt directory")
    require(("proxy" in plan.topology(slot)) == (handoff is not None), "qualified handoff")
    inherited.ports_free(ports)     # a conflicting proxy or role blocks before any record
    admitted = (admission or admit)(slot)
    # The archive bound is computed before the spend and long before B (a
    # comparison slot's opportunity ledger alone can take longer than MARGIN_US).
    bound = archive_bound(slot)
    require(storage is not None and callable(getattr(storage, "reserve_native", None)),
            "native reservation ledger not bound")
    docs = None if reservations is None else reservations_match(reservations, slot, run, admission)
    authority.bootstrap(series_root, number, run, slot, authorization, clock,
                        directory=directory if reserved else None)
    docs = reserve(storage, slot, run, admitted) if docs is None else docs
    if not reserved:
        directory.mkdir(mode=0o700)
    B = clock()+MARGIN_US if B is None else integer(B, clock()+1)
    ctx = plan.Context(slot, run, B, directory)
    d = deadlines(slot, B)
    owner = ledger.Owner(ctx, number, storage, precheck, docs, bound)
    for role, doc in docs.items():
        immutable(directory/(role+".reserved"), doc)
    material = tls_material(directory) if material is None else material

    failure = supervisor.channels.FailurePipe(directory) if handoff else None

    def work():
        prepared = prepare(ctx, number)
        require(prepared.context == ctx and prepared.attempt.number == number, "prepared identity")
        # The retained private inputs stay inside the bound the setup share reserved.
        require(sum(map(len, prepared.documents.values()))+RECORD_B <= bound, "private archive bound")
        owner.client.call("archive", manifest=prepared.attempt.manifest_sha256,
                          documents={k: v.hex() for k, v in prepared.documents.items()})
        return supervisor.Launcher(prepared, d, series_root, command, precheck=owner.client.quota,
                                   material=material, clock=clock, handoff=handoff,
                                   storage=owner.client, reserved=docs, failure=failure).run()

    if gauge is None and slot.fixture == c.Fixture.CONCURRENT:
        # RECORD 8, rows 9-12 only. No extension can start before publish_from.
        gauge = supervisor.Gauge(directory, clock=clock, setup_until=d.publish_from)
    try:
        code, end = supervisor.run(directory, d, work, ports=ports, clock=clock, gauge=gauge, owner=owner, failure=failure,
                                   vetoed=lambda: bool(authority.vetoes(series_root)))
    finally:
        if failure:
            failure.close()
        owner.server.close()
        owner.client.sock.close()
    # Deterministic recomputation, independent of the worker's own summary.
    try:
        att, documents = recompute(directory, prepare, ctx, number, clock)
    except BaseException:
        if not (directory/"archive.json").exists():
            retain(directory, storage, None, bound)
        raise
    if not (directory/"archive.json").exists():
        retain(directory, storage, None, bound)
    lock = Interlock(ctx, att.manifest_sha256, d, series_root, clock, handoff)
    audit = setup.reconstruct(lock, series_root, number, complete=True)
    try:
        require(owner.archived and all((directory/ARCHIVE/name).read_bytes() == data
                                       for name, data in documents.items()), "private archive")
        ledger.settle(owner, audit)
    except setup.BAD:
        audit.issues.add("launcher", None, "gap", "W4 settlement")
        storage.failed = True
    from . import retention
    try:
        retention.check(directory, caps=storage.caps)
    except (ValueError, OSError):
        audit.issues.add("guard", None, "fault", "retained cap")
    if audit.hold:
        from dataclasses import replace
        audit.facts = replace(audit.facts, ordinary_cause=False)
    return att, d, audit, end
