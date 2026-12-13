"""One bounded development run. The default acceptance criterion requires controls."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

from fixture import DEFAULT_RANGE, OUT, digest, make_plan, port_map, require
from provenance import BIN, HARNESS, TRACKED, pinned_build

START_DELAY_US = 2_500_000
DEADLINE_US = 25_000_000
ENV = {"PATH": "/usr/bin:/bin", "RUST_LOG": "warn", "TOKIO_WORKER_THREADS": "2"}


def now():
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC) // 1000


def save(path, value):
    with path.open("x") as output:
        json.dump(value, output, indent=2, sort_keys=True)
        output.write("\n")


def ephemeral_tls(cert, fd, timeout):
    subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt",
                    "ec_paramgen_curve:prime256v1", "-nodes", "-days", "1",
                    "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-addext", "basicConstraints=critical,CA:FALSE", "-keyout", f"/proc/self/fd/{fd}",
                    "-out", cert], check=True, env=ENV, pass_fds=(fd,), timeout=timeout,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def commands_for(folder, plan, fd):
    """Exact child argv, including the run-local TLS and endpoint paths."""
    require(type(fd) is int and fd >= 3, "invalid disposable descriptor")
    cert, planfile = folder/"loopback.pem", folder/"plan.json"
    cmd = [BIN/"moq-relay-ietf", "--bind", f"127.0.0.1:{plan['ports']['relay']}",
           "--a5-plan", planfile, "--coordinator-file", folder/"coordinator.json",
           "--tls-cert", cert, "--tls-root", cert, "--tls-key", f"/proc/self/fd/{fd}"]
    if plan["controls"]:
        cmd.extend(["--quic-cc", plan["cc"]])
    if plan["path"] == "prebuilt":
        cmd.append("--a5-prebuilt")
    if plan["qlog"]:
        cmd.extend(["--qlog-dir", folder/"qlog"])
    return {"relay": list(map(str, cmd)), **{
        role: [str(BIN/"a5_client"), str(planfile), role] for role in plan["ledger"]}}


def launch(args):
    require(re.fullmatch("[a-z0-9][a-z0-9_-]{0,47}", args.run), "invalid run name")
    ports = port_map(args.n, args.port_range, args.ports)
    build = pinned_build()
    folder = OUT / "fix2_runs" / build["head"] / args.run
    folder.parent.mkdir(parents=True, exist_ok=True)
    folder.mkdir(mode=0o700)
    start = now()
    end = start + DEADLINE_US
    launcher_error = None
    children = {}
    commands = {}
    cert = folder / "loopback.pem"
    # Disposable child-only TLS material. No existing credentials, disk key
    # or key log. The client trusts only the run's self-signed certificate.
    fd = os.memfd_create("loopback-tls")
    planfile = folder / "plan.json"

    def remaining():
        left = end - now()
        require(left > 0, "run deadline")
        return left / 1_000_000

    def spawn(role, command, fds=()):
        commands[role] = list(map(str, command))
        with (folder / f"{role}.log").open("xb") as log:
            children[role] = subprocess.Popen(command, cwd=folder, env=ENV, pass_fds=fds,
                                               stdout=log, stderr=subprocess.STDOUT)

    def wait_ready(*roles):
        while not all((folder / f"{role}.ready").is_file() for role in roles):
            for name, child in children.items():
                require(child.poll() is None, f"{name} ended before {roles}")
            require(now() < plan["t0_us"], f"late startup {roles}")
            time.sleep(0.005)

    try:
        ephemeral_tls(cert, fd, remaining())
        plan = make_plan(args.run, now() + START_DELAY_US, args.n, args.allocation, args.cc,
                         not args.off, args.fault, args.path, args.qlog, ports)
        save(planfile, plan)
        save(folder / "manifest.json", dict(**build, tls_fd=fd, plan_sha256=digest(planfile),
             started_us=start, command=[str(Path(sys.argv[0]).resolve()), *sys.argv[1:]], seed=plan["seed"]))
        argv = commands_for(folder, plan, fd)
        if args.qlog:
            (folder / "qlog").mkdir()
        spawn("relay", argv["relay"], (fd,))
        os.close(fd)
        fd = None
        wait_ready("relay")
        spawn("shared", argv["shared"])
        wait_ready("announced")
        for viewer in plan["ledger"]:
            if viewer != "shared":
                spawn(viewer, argv[viewer])
        wait_ready(*plan["ledger"])
        ready = now()
        require(ready < plan["t0_us"], "late barrier")
        for role in plan["ledger"]:
            children[role].wait(timeout=remaining())
        require(children["relay"].poll() is None, "early relay exit")
        children["relay"].terminate()
        children["relay"].wait(timeout=remaining())
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        if not planfile.exists():
            raise
        launcher_error = str(exc)
        print(f"launcher failed: {exc}", file=sys.stderr)
    finally:
        if fd is not None:
            os.close(fd)
        for child in children.values():
            if child.poll() is None:
                child.terminate()
        for child in children.values():
            try:
                child.wait(timeout=1)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
        save(folder / "processes.json", dict(commands=commands, ready_us=locals().get("ready"),
             exits={role: child.returncode for role, child in children.items()},
             start_us=start, stop_us=now(), launcher_error=launcher_error))
    return folder


def arguments():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("run")
    parser.add_argument("--n", required=True, type=int, choices=(1, 3))
    parser.add_argument("--allocation", choices=("fixed", "swap"), default="fixed")
    parser.add_argument("--path", choices=("bind", "prebuilt"), default="bind")
    parser.add_argument("--cc", choices=("bbr", "cubic"), default="bbr")
    parser.add_argument("--off", action="store_true")
    parser.add_argument("--qlog", action="store_true")
    ports = parser.add_mutually_exclusive_group()
    ports.add_argument("--port-range", type=int, nargs=2, default=DEFAULT_RANGE, metavar=("LOW", "HIGH"))
    ports.add_argument("--ports", type=int, nargs="+", help="relay shared v0 [v1 v2]")
    faults = parser.add_mutually_exclusive_group()
    for fault in ("expiry", "late_open", "reset_up", "reset_down"):
        faults.add_argument("--" + fault.replace("_", "-"), dest="fault", action="store_const", const=fault)
    return parser


def check_launch(folder, plan, manifest, processes):
    build = pinned_build()
    require(all(manifest[k] == value for k, value in build.items())
            and type(manifest["seed"]) is int and manifest["seed"] == plan["seed"],
            "source, binary, harness or seed mismatch")
    argv = manifest["command"]
    require(type(argv) is list and argv and all(type(s) is str for s in argv)
            and argv[0] in {str(d/"launch.py") for d in (HARNESS, TRACKED)}, "launcher path")
    try:
        args = arguments().parse_args(argv[1:])
    except SystemExit as exc:
        raise ValueError("invalid launch arguments") from exc
    require(folder.name == plan["run"] == args.run and
            (args.n, args.allocation, args.path, args.cc, not args.off, args.qlog, args.fault,
             port_map(args.n, args.port_range, args.ports)) ==
            tuple(plan[k] for k in ("n", "allocation", "path", "cc", "controls", "qlog", "fault", "ports")),
            "launch arguments differ from plan")
    require(processes["commands"] == commands_for(folder.resolve(), plan, manifest["tls_fd"]),
            "child commands differ from plan")


def main():
    folder = launch(arguments().parse_args())
    from check import verdict
    return verdict(folder)


if __name__ == "__main__":
    sys.exit(main())
