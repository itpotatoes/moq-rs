"""REHEARSAL — not evidence. Run from an isolated interpreter, one case per invocation."""
import argparse
import json
import os
from pathlib import Path
import sys


def checkout(path):
    # Check before importing any module from a CLI-selected path.
    if (not path.is_absolute() or path.anchor != "/" or ".." in path.parts
            or any(x.startswith("i2_series_") for x in path.parts)
            or any(p.is_symlink() for p in (*reversed(path.parents), path))
            or path.resolve() != path or not (path/"i2_run.py").is_file()):
        raise ValueError("canonical I2 checkout required")
    sys.path.insert(0, str(path))
    import i2
    from i1.pins import REPO
    if REPO != path or Path(i2.__file__).resolve() != path/"i2/__init__.py":
        raise ValueError("checkout import mismatch")
    # The tool may live outside the checkout under test. All production
    # imports (including the Q11 chain) must come from that checkout.
    if "i2.rehearse" not in sys.modules:
        from importlib.util import module_from_spec, spec_from_file_location
        spec = spec_from_file_location("i2.rehearse", Path(__file__).resolve().with_name("__init__.py"))
        module = module_from_spec(spec)
        sys.modules[spec.name] = i2.rehearse = module
        spec.loader.exec_module(module)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--checkout", type=Path, required=True)
    parser.add_argument("--base", type=Path)
    parser.add_argument("--tag", help="one new direct child per case, default random")
    parser.add_argument("--case", required=True, help="lifecycle_A, lifecycle_B, udp_pressure, pressure, "
                        "udp_ample, udp_step, ample_full, ample_sub, step_full, step_sub or comparison")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--plan", action="store_true", help="describe only, no sockets, processes or files")
    mode.add_argument("--live", action="store_true", help="real loopback, only after student approval")
    args = parser.parse_args(argv)
    checkout(args.checkout)
    from i2.rehearse import LABEL, summary
    from i2.rehearse.workspace import CASES, DEFAULT, Case, Scratch, single_case
    if args.case not in CASES:
        parser.error("unknown case, choose one of "+", ".join(CASES))
    case = Case(args.case, args.base or DEFAULT, os.urandom(8).hex() if args.tag is None else args.tag)
    case.check_new()
    planned = case.describe()
    if args.plan:
        print(json.dumps(planned, ensure_ascii=False, separators=(",", ":")))
        return 0
    if not sys.flags.isolated or not sys.dont_write_bytecode or "I1_LITE_RECORDED" in os.environ:
        raise ValueError("use -B -I and a clean environment")
    from i2.rehearse import operator
    os.umask(0o077)
    os.environ["GIT_OPTIONAL_LOCKS"] = "0"
    os.environ["CARGO_NET_OFFLINE"] = "true"
    with single_case() as lock:
        scratch = Scratch(case)
        print(LABEL, scratch.home, flush=True)
        out = dict(label=LABEL, plan=planned, dispatches=[], errors=[], ports_before=None, ports_after=None)
        operator.execute(scratch, out, lock=lock)
        scratch.check_identity()
        summary.write(scratch.home, out)
        print(LABEL, "exit", out["exit"], scratch.home/"summary.md")
        return out["exit"]


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"REHEARSAL — not evidence | refused or interrupted | {type(exc).__name__} {exc}", file=sys.stderr)
        sys.exit(2)
