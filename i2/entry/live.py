"""Production bootstrap for one media attempt: guard, launcher, independent audit.

The caller supplies the authorized slot, try and fresh run. B is fixed here,
before any spawn, and t0 = B + 20 s. Preparation runs after B inside the
sampled worker. The audit recomputes the deterministic manifest and reads
only primary evidence. No retry is scheduled here.
"""
from i1.common import integer, now, require
from i1 import guard as inherited
from i2 import plan
from . import setup, supervisor
from .release import Interlock
from .timeline import deadlines

MARGIN_US = 250_000       # guard and sampler armed before B


def attempt(directory, slot, number, run, *, prepare, command, series_root, precheck,
            material=lambda: -1, ports=inherited.PORTS, clock=now, B=None, gauge=None):
    """Run one attempt in a fresh directory. Returns (attempt, deadlines, audit, guard_end)."""
    require(not directory.exists(), "fresh attempt directory")
    integer(number, 1, 3)
    inherited.ports_free(ports)     # a conflicting proxy or role blocks before any record
    B = clock()+MARGIN_US if B is None else integer(B, clock()+1)
    ctx = plan.Context(slot, run, B, directory)
    d = deadlines(slot, B)
    directory.mkdir(mode=0o700)

    def work():
        prepared = prepare(ctx, number)
        require(prepared.context == ctx and prepared.attempt.number == number, "prepared identity")
        return supervisor.Launcher(prepared, d, series_root, command, precheck=precheck,
                                   material=material, clock=clock).run()

    code, end = supervisor.run(directory, d, work, ports=ports, clock=clock, gauge=gauge)
    # Deterministic recomputation, independent of the worker's own summary.
    prepared = prepare(ctx, number)
    lock = Interlock(ctx, prepared.attempt.manifest_sha256, d, series_root, clock)
    audit = setup.reconstruct(lock, series_root)
    return prepared.attempt, d, audit, end
