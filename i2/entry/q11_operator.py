"""RECORD 11 and RECORD 13. One conditional handoff, with three independently recorded grants."""
import argparse
from dataclasses import dataclass
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from i1.common import now, require
from i1.pins import REPO
from i2 import cursor
from . import authority, q11, readiness, supervisor


@dataclass(frozen=True)
class Job:
    root: Path
    inputs: str
    a_start: str
    a_review: str
    b_start: str

    @property
    def steps(self):
        return (("readiness_row", 3, self.a_start), ("readiness_review", 3, self.a_review),
                ("readiness_row", 4, self.b_start))


def invoke(job, action, row, grant):
    """Only selected by the explicit live CLI. Each guard requires its own child."""
    cmd = [sys.executable, "-B", str(REPO/"i2_run.py"), action, "--root", str(job.root),
           "--authorization", grant, "--inputs", job.inputs, "--target", f"row-{row}", "--attempt", "1"]
    return subprocess.run(cmd, cwd=REPO, check=False, stdin=subprocess.DEVNULL,
                          env=dict(os.environ, I2_CONTROLLER=supervisor.controller_token(),
                                   PYTHONPYCACHEPREFIX=str(job.root/("cache-"+grant)))).returncode


def chain(job, dispatch, checker, *, clock=now):
    """The harness checks authority, veto and durable begin under lock at the actual spend."""
    out = dict(version="mv.i2.q11.operator.2", status="HOLD", phase="advance", durations_us={})
    root = job.root
    try:
        identity = readiness.series_of(root)
        series = identity.stable_id
        ladder = readiness.Ladder(root, series)

        def state(expected):
            led = ladder.ledger()
            require(led.inputs == job.inputs, "candidate drift")
            require(led.next() == expected, f"ladder expected {expected}, got {led.next()}")
            return led

        def verify(step):
            action, n, sha = step
            return authority.verify(root, sha, action=action, target=f"row-{n}", attempt=1,
                                    series_id=series, inputs_sha256=job.inputs)

        def spend(index, phase, begin=None):
            out["phase"] = phase
            step = job.steps[index]
            verify(step)
            if begin is not None:
                q11.elapsed(begin, clock())
            require(not authority.vetoes(root), "veto before dispatch")
            start = now()
            rc = dispatch(job, *step)
            out["durations_us"][phase] = now()-start
            require(rc == 0, f"{phase} dispatch exit {rc}")

        state(("start", 3, 1))
        require(not cursor.Cursor(identity).status().used, "prior comparison")
        reviews = {verify(step).review_sha256 for step in job.steps}
        require(len(reviews) == 3 and reviews.isdisjoint(r.get("review") for r in ladder.records()),
                "reused review digest")
        spend(0, "A")
        a = state(("review", 3)).begin_of(3, 1)
        require(a["authorization"] == job.a_start, "A authorization")
        out.update(series=series, a_run=a["run"], begin_us=a["at"])
        spend(1, "review")
        decision, = state(("start", 4, 1)).reviews[3]
        require(decision["authorization"] == job.a_review, "review authorization")
        require(decision["status"] == "pass" and not decision["pending"] and not decision["carried"],
                "A review incomplete")
        out["phase"] = "checker"
        start = now()
        packet = out["packet"] = checker(root, ladder.path/"row-3"/a["run"], ladder.path/"ledger")
        out["durations_us"]["checker"] = now()-start
        require(packet["verdict"] == "PASS" and not packet["reasons"], "A checker HOLD")
        require((packet["series"], packet["candidate"], packet["run"], packet["begin_us"], packet["report"])
                == (series, job.inputs, a["run"], a["at"], decision["report"]), "A packet binding")
        # Reopen after the independent replay. No preliminary check reserves the grant.
        current = state(("start", 4, 1))
        require(current.begin_of(3, 1) == a and current.reviews[3] == [decision], "A changed during check")
        spend(2, "B", a["at"])
        out["phase"] = "settlement"
        led = state(("review", 4))
        b = led.begin_of(4, 1)
        result, = led.results[4]
        wall = result["at"]-a["at"]
        a_result = led.results[3][0]["at"]
        spans = [a_result-a["at"], result["at"]-b["at"]]
        active = sum(spans)
        out.update(b_run=b["run"], b_begin_us=b["at"]-a["at"], b_result_us=wall,
                   spans_us=spans, gap_us=b["at"]-a_result, active_us=active)
        require(b["authorization"] == job.b_start, "B authorization")
        require(a_result <= b["at"], "lifecycle order")
        require(b["at"] <= result["at"], "reversed settlement")
        require(active <= readiness.LIFECYCLE_WALL_US, "active wall exceeded")
        require(not authority.vetoes(root), "veto during B")
        out.update(status="B_SETTLED", next=led.next())
    except Exception as exc:
        out["reason"] = f"{type(exc).__name__} {exc}"[:400]
    return out


def rehearse(scratch, case):
    """Always create a private session. The child only knows joined offline libtests."""
    folder = Path(tempfile.mkdtemp(prefix="q11-", dir=scratch.resolve()))
    print("Synthetic evidence", folder, file=sys.stderr, flush=True)
    trace = folder/"bind.trace"
    cmd = ["strace", "--seccomp-bpf", "-f", "-qq", "-e", "signal=none", "-e", "trace=bind",
           "-e", "inject=bind:error=EACCES", "-o", str(trace), sys.executable, "-B", "-m",
           "i2.tests.joined.q11_rehearsal", str(folder), case]
    result = subprocess.run(cmd, cwd=REPO, check=False,
                            env=dict(os.environ, I2_CONTROLLER=supervisor.controller_token(),
                                     TMPDIR=str(folder), PYTHONPYCACHEPREFIX=str(folder/"cache")))
    require(not trace.read_bytes(), "attempted bind in rehearsal")
    return result.returncode


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--live", action="store_true")
    mode.add_argument("--rehearse", action="store_true")
    p.add_argument("--student-go", action="store_true", help="student approved this run and is watching")
    p.add_argument("--root", type=Path)
    for name in ("inputs", "a-start", "a-review", "b-start"):
        p.add_argument("--"+name)
    p.add_argument("--scratch", type=Path)
    p.add_argument("--case", choices=("positive", "missing", "gap", "veto", "timeout", "checker"))
    args = p.parse_args(argv)
    values = (args.root, args.inputs, args.a_start, args.a_review, args.b_start)
    if args.rehearse:
        if args.scratch is None or args.student_go or any(values):
            p.error("rehearsal takes only --scratch and optional --case")
        return rehearse(args.scratch, args.case or "positive")
    if not args.live or not args.student_go or not all(values) or args.scratch or args.case:
        p.error("live requires --student-go, --root, --inputs and all three advance grants only")
    result = chain(Job(*values), invoke, q11.check)
    print(json.dumps(result, separators=(",", ":")))
    return int(result["status"] != "B_SETTLED")


if __name__ == "__main__":
    raise SystemExit(main())
