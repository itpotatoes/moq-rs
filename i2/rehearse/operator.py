"""One real production dispatch at a time. No replacement bindings or retries."""
from contextlib import contextmanager
import os
import resource
import selectors
import signal
import subprocess
import sys

from i1 import guard, pins
from i1.common import now, require
from i2 import cursor
from i2.entry import authority, live, q11, q11_operator, supervisor

from . import LABEL, summary
from .workspace import check_base, udp


def ports():
    require(guard.PORTS == (*range(47800, 47806), *range(47810, 47813)), "port list drift")
    failures = {}
    for port in guard.PORTS:
        try:
            guard.ports_free((port,))
        except OSError as exc:
            failures[port] = str(exc)
    require(not failures, f"unavailable loopback ports {failures}")


def command(args, cache):
    # Isolated mode omits the checkout from sys.path. Put back only cwd,
    # explicitly pinned to the checkout, and run the production file as main.
    return [sys.executable, "-B", "-I", "-X", "pycache_prefix="+str(cache), "-c",
            "import os,runpy,sys; sys.path.insert(0,os.getcwd()); "
            "runpy.run_path('i2_run.py',run_name='__main__')", *args]


class Stop:
    def __init__(self):
        self.reason = None

    def requested(self, sig, frame):
        self.reason = signal.Signals(sig).name

    @contextmanager
    def watch(self):
        prior = {sig: signal.signal(sig, self.requested) for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)}
        try:
            yield
        finally:
            for sig, handler in prior.items():
                signal.signal(sig, handler)


class Operator:
    def __init__(self, session, out, stop, lock):
        self.session = session
        self.out = out
        self.stop = stop
        self.lock = lock

    def _wait(self, proc, log):
        # Drain even after the bounded tail fills. Never terminate a guard or
        # orphan an authorized child on Ctrl-C. Request its normal sticky veto.
        buf = bytearray()
        vetoed = False
        with selectors.DefaultSelector() as selector:
            selector.register(proc.stdout, selectors.EVENT_READ)
            while selector.get_map() or proc.poll() is None:
                for key, _ in selector.select(.25):
                    data = os.read(key.fd, 65536)
                    if not data:
                        selector.unregister(key.fd)
                    buf.extend(data)
                    del buf[:-262144]
                if not vetoed:
                    try:
                        check_base(self.session.case.base)
                        require(not self.stop.reason, self.stop.reason)
                    except (ValueError, OSError) as exc:
                        self.stop.reason = summary.error(exc)
                        vetoed = True
                        try:
                            self.session.scratch.check_identity()
                            authority.veto(self.session.root, self.stop.reason, "rehearsal")
                        except Exception as failure:
                            log["veto_error"] = summary.error(failure)
        log["output_tail"] = buf.decode(errors="replace")
        return proc.wait()

    def invoke(self, action, target):
        s = self.session
        args = s.arguments(action, target)
        require(not self.stop.reason, self.stop.reason)
        s.case.capacity()
        cache = s.scratch.home/f"cache-{action}-{target}"
        cmd = command(args, cache)
        env = dict(os.environ, I2_CONTROLLER=supervisor.controller_token(),
                   PYTHONPYCACHEPREFIX=str(cache), TMPDIR=str(s.scratch.home))
        log = dict(label=LABEL, action=action, target=target, argv=cmd, exit=None, start_us=now())
        self.out["dispatches"].append(log)
        try:
            # Keep the same flock alive even if the driver dies during dispatch.
            with subprocess.Popen(cmd, cwd=pins.REPO, env=env, stdin=subprocess.DEVNULL, pass_fds=(self.lock,),
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True) as proc:
                log["exit"] = self._wait(proc, log)
        finally:
            log["elapsed_us"] = now()-log["start_us"]
        sha = s.grants[action, target]
        receipt = summary.optional(s.root/"authority/consumed"/sha)
        if receipt:
            a = authority.load(s.root, sha)
            log["grant_margin_us"] = a.not_after_us-receipt["at"]
            if s.permission:
                log["lead_margin_us"] = s.permission.launch_us-receipt["at"]-live.COMPARISON_LEAD_US
        log["ladder_next"] = s.ladder.ledger().next()
        return log["exit"]

    def checker(self, root, path, ledger):
        start = now()
        packet = self.out["q11"] = q11.check(root, path, ledger)
        self.out["checker_us"] = now()-start
        return packet

    def check_a(self):
        ladder = self.session.ladder
        led = ladder.ledger()
        if led.begins.get(3) and "q11" not in self.out:
            path = ladder.path/"row-3"/led.begin_of(3, 1)["run"]
            self.checker(ladder.root, path, ladder.path/"ledger")

    def review_row(self, n):
        led = self.session.ladder.ledger()
        expected = ("handoff" if udp(n) else "review", n)
        require(led.next() == expected, f"review not reachable: {led.next()}")
        require(self.invoke("readiness_review", f"row-{n}") == 0, "review dispatch failed")
        led = self.session.ladder.ledger()
        if udp(n):
            require(n in led.handoffs, "no handoff")
        else:
            require(led.reviews[n][-1]["status"] == "pass", f"review {led.reviews[n][-1]['status']}")
        require(led.next()[0] in ("start", "review"), f"ladder stopped: {led.next()}")

    def run(self):
        s = self.session
        n = s.case.number
        try:
            if n == 4:
                job = q11_operator.Job(s.root, s.inputs, s.grants["readiness_row", "row-3"],
                                       s.grants["readiness_review", "row-3"], s.grants["readiness_row", "row-4"])

                def dispatch(job, action, number, grant):
                    require(grant == s.grants[action, f"row-{number}"], "Q11 grant")
                    return self.invoke(action, f"row-{number}")

                chain = q11_operator.chain(job, dispatch, self.checker)
                self.out["chain"] = {k: v for k, v in chain.items() if k != "packet"}
                require(chain["status"] == "B_SETTLED", chain.get("reason", "B not settled"))
            else:
                require(self.invoke(*next(s.case.actions())) == 0, "start dispatch failed")
            if n == 14:
                state = cursor.Cursor(s.identity).status()
                require(state.index == 1 and state.stopped is None and state.pending is None,
                        f"comparison did not advance: {state.stopped}")
            else:
                self.review_row(n)
        finally:
            if n in (3, 4):
                self.check_a()
        if n == 3:
            require(self.out["q11"]["verdict"] == "PASS", "A checker HOLD")
        s.check()


def execute(scratch, out, *, lock):
    from .seed import Session
    stop = Stop()
    with stop.watch():
        try:
            started = now()
            session = Session(scratch).prepare()
            out.update(prepare_us=now()-started, candidate=session.inputs, series=session.identity.stable_id)
            session.check()
            scratch.case.capacity()
            require(not stop.reason, stop.reason)
            out["ports_before"] = "checking"
            ports()
            out["ports_before"] = "free"
            Operator(session, out, stop, lock).run()
        except Exception as exc:
            out["errors"].append(summary.error(exc))
        finally:
            if out.get("ports_before") == "free":
                try:
                    ports()
                    out["ports_after"] = "free"
                except Exception as exc:
                    out["ports_after"] = "failed"
                    out["errors"].append("postflight "+summary.error(exc))
            elif out.get("ports_before") == "checking":
                out["ports_before"] = "failed"
            if stop.reason:
                out["errors"].append(stop.reason)
            try:
                summary.collect(scratch.root, scratch.case, out)
            except Exception as exc:
                out["errors"].append("collection "+summary.error(exc))
            out["driver_peak_B"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024
            out["child_peak_B"] = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss*1024
            out["elapsed_us"] = now()-started
    for attempt in out.get("attempts", []):
        if attempt.get("errors") or attempt.get("audit_hold"):
            out["errors"].append(f"row {attempt['row']} audit or collection failed")
    out["exit"] = int(bool(out["errors"]))
