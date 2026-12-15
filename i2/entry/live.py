"""Production bootstrap for one media attempt: guard, launcher, independent audit.

The caller supplies the authorized slot, try and fresh run, the series root
holding the spent authorization, and the attempt's W4 storage ledger. Before
any directory or process exists the bootstrap proves the authorized
reservation, admits the attempt's native budget under the Q13 media cap and
reserves every media role's native journal through W4. B is fixed here, before
any spawn, and t0 = B + 20 s. Preparation runs after B inside the sampled
worker. The audit recomputes the deterministic manifest in a bounded child and
reads only primary evidence. No retry is scheduled here.
"""
from fractions import Fraction
from functools import lru_cache
from math import ceil
import os
import select
import signal
import sys

from i1.common import integer, now, require
from i1 import guard as inherited
from i1.launch import immutable
from i2 import plan, schema as c
from i1.schema import LIMITS as LIMITS_I1
from i2.capture.storage import LIMITS, MIB, RESERVE, SHARD, WIDTH, Caps
from . import authority, setup, supervisor
from .release import Interlock, sessions
from .timeline import READY_US, SAMPLE_US, deadlines

TRANSPORT_US = LIMITS_I1["transport_sample_us"]   # I1/W1 10 ms transport grid

MARGIN_US = 250_000       # guard and sampler armed before B
TLS_TIMEOUT_S = 3         # i1/lite.py:353 passes the same A6 timeout
# Native journal reservation margin over the planned bound B_r.
# PROVISIONAL, PENDING COORDINATOR DECISION (W8B open item 2, PY F14).
MARGIN = 0.25
EXPORT_ROW_B = 2048       # W8 derivative rows (records.py) stay inside the 2,048 B native slot
RECOMPUTE_US = READY_US   # the preparation budget a worker has before the ready deadline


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


def census_rows(slot, role):
    """The W4 producer census (i2/capture/burst.py `census`) for one media role
    with its envelope counts replaced by the slot's planned visual objects,
    ticks, reports, viewers and sessions, and its socket sample term by the
    slot's own B..reap 100 ms grid. At the concurrent envelope this equals
    `burst.bounded()` row for row."""
    require(role in supervisor.MEDIA and role in plan.topology(slot), "media role")
    n = _counts(slot)
    d = deadlines(slot, 0x10_0000_0000)
    samples = ceil((d.reap-d.B)/SAMPLE_US)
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
        sub_fence=3360*relay, sub_task=s*(16384+256), writer_charge=sending*n["visual"], poll_totals=jobs,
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


def _ceil_mib(x):
    return ceil(x/MIB)*MIB


def budget(slot):
    """Native reservation budget of one media attempt (PY F14). Pure: frozen
    plan and W4/W1 constants only, no measured value.

    B_r = 1 MiB seal reserve + rows x WIDTH + both shard ends per shard (the
    accounting `record.rs` and W4 `native` enforce); R_r = ceil_MiB(B_r x (1 +
    MARGIN)). The other Q13-counted items of the attempt are the launcher,
    guard and (shaped) proxy category ceilings, the W4 seal reserve, the private
    input archive ceiling and the W8 derivative export."""
    roles = [r for r in plan.topology(slot) if r in supervisor.MEDIA]
    native = {}
    for role in roles:
        rows = planned_rows(slot, role)
        bound = MIB + rows*WIDTH + 2*WIDTH*ceil(rows/SHARD)
        native[role] = dict(rows=rows, bound_B=bound,
                            reserved_B=_ceil_mib(Fraction(bound)*(1+Fraction(str(MARGIN)))))
    d = deadlines(slot, 0x10_0000_0000)
    samples = ceil((d.reap-d.B)/SAMPLE_US)+1
    export = EXPORT_ROW_B*(samples+ceil(samples/32)+16+6*len(roles))
    other = dict(launcher=LIMITS["launcher"], guard=LIMITS["guard"],
                 proxy=LIMITS["proxy"] if "proxy" in plan.topology(slot) else 0,
                 seal=RESERVE, private_archive=LIMITS["private_archive"], export=export)
    total = sum(x["reserved_B"] for x in native.values())+sum(other.values())
    cap = Caps().media
    return dict(native=native, other=other, total_B=total, cap_B=cap, headroom_B=cap-total)


def admit(slot):
    """Refuse an attempt whose native reservations and other Q13 items exceed
    the media attempt cap M. Callable before any spend; never widens a cap."""
    b = budget(slot)
    require(b["total_B"] <= b["cap_B"], "native budget exceeds the media attempt cap")
    return b


def reserve(storage, slot, run, admitted):
    """Charge each media role's native journal through W4 `Storage.reserve_native`
    and return the `<role>.reserved` documents `Wired::bind` reads."""
    docs = {}
    for role, x in admitted["native"].items():
        storage.reserve_native(role, x["reserved_B"])
        docs[role] = dict(role=role, run=run, budget_B=x["reserved_B"], bound_B=x["bound_B"], rows=x["rows"])
    return docs


def recompute(directory, prepare, ctx, number, clock=now):
    """Deterministic manifest recomputation in a bounded child that is always
    reaped and recorded (PY F16): a stalled preparation cannot block settlement."""
    r, w = os.pipe()
    sys.stdout.flush()
    sys.stderr.flush()
    pid = os.fork()
    if not pid:
        try:
            os.close(r)
            prepared = prepare(ctx, number)
            require(prepared.context == ctx and prepared.attempt.number == number, "prepared identity")
            raw = prepared.attempt.dumps()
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
    return c.Attempt.loads(b"".join(chunks))


def reservations_match(docs, slot, run, admission=None):
    """Pre-spend reservations (runner, series) name this run and exactly the
    admitted native budget of every media role of the slot."""
    admitted = (admission or admit)(slot)
    require(type(docs) is dict and set(docs) == set(admitted["native"]) and all(
        docs.get(r) == dict(role=r, run=run, budget_B=x["reserved_B"], bound_B=x["bound_B"], rows=x["rows"])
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
    require(storage is not None and callable(getattr(storage, "reserve_native", None)),
            "native reservation ledger not bound")
    docs = None if reservations is None else reservations_match(reservations, slot, run, admission)
    authority.bootstrap(series_root, number, run, slot, authorization, clock,
                        directory=directory if reserved else None)
    docs = reserve(storage, slot, run, admitted) if docs is None else docs
    if not reserved:
        directory.mkdir(mode=0o700)
    for role, doc in docs.items():
        immutable(directory/(role+".reserved"), doc)
    material = tls_material(directory) if material is None else material
    B = clock()+MARGIN_US if B is None else integer(B, clock()+1)
    ctx = plan.Context(slot, run, B, directory)
    d = deadlines(slot, B)

    def work():
        prepared = prepare(ctx, number)
        require(prepared.context == ctx and prepared.attempt.number == number, "prepared identity")
        return supervisor.Launcher(prepared, d, series_root, command, precheck=precheck,
                                   material=material, clock=clock, handoff=handoff).run()

    code, end = supervisor.run(directory, d, work, ports=ports, clock=clock, gauge=gauge,
                               vetoed=lambda: bool(authority.vetoes(series_root)))
    # Deterministic recomputation, independent of the worker's own summary.
    att = recompute(directory, prepare, ctx, number, clock)
    lock = Interlock(ctx, att.manifest_sha256, d, series_root, clock, handoff)
    audit = setup.reconstruct(lock, series_root, number)
    return att, d, audit, end
