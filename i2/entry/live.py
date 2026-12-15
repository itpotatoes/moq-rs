"""Production bootstrap for one media attempt: guard, launcher, independent audit.

The caller supplies the authorized slot, try and fresh run. B is fixed here,
before any spawn, and t0 = B + 20 s. Preparation runs after B inside the
sampled worker. The audit recomputes the deterministic manifest and reads
only primary evidence. No retry is scheduled here.
"""
import os

from i1.common import integer, now, require
from i1 import guard as inherited
from i2 import plan
from . import setup, supervisor
from .release import Interlock
from .timeline import deadlines

MARGIN_US = 250_000       # guard and sampler armed before B
TLS_TIMEOUT_S = 3         # i1/lite.py:353 passes the same A6 timeout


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


def attempt(directory, slot, number, run, *, prepare, command, series_root, precheck,
            material=None, ports=inherited.PORTS, clock=now, B=None, gauge=None, handoff=None):
    """Run one attempt in a fresh directory. Returns (attempt, deadlines, audit, guard_end).
    `material` defaults to the A6 ephemeral TLS binding; `handoff` is the
    qualified W6 handoff document a proxy topology requires."""
    require(not directory.exists(), "fresh attempt directory")
    integer(number, 1, 3)
    require(("proxy" in plan.topology(slot)) == (handoff is not None), "qualified handoff")
    inherited.ports_free(ports)     # a conflicting proxy or role blocks before any record
    material = tls_material(directory) if material is None else material
    B = clock()+MARGIN_US if B is None else integer(B, clock()+1)
    ctx = plan.Context(slot, run, B, directory)
    d = deadlines(slot, B)
    directory.mkdir(mode=0o700)

    def work():
        prepared = prepare(ctx, number)
        require(prepared.context == ctx and prepared.attempt.number == number, "prepared identity")
        return supervisor.Launcher(prepared, d, series_root, command, precheck=precheck,
                                   material=material, clock=clock, handoff=handoff).run()

    code, end = supervisor.run(directory, d, work, ports=ports, clock=clock, gauge=gauge)
    # Deterministic recomputation, independent of the worker's own summary.
    prepared = prepare(ctx, number)
    lock = Interlock(ctx, prepared.attempt.manifest_sha256, d, series_root, clock, handoff)
    audit = setup.reconstruct(lock, series_root)
    return prepared.attempt, d, audit, end
