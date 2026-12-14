"""Run with python -I -B i2/tests/plan/mutations.py. Private, one-action source overlays."""
import importlib
import json
from pathlib import Path
import subprocess
import sys
import unittest


ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
HOOKS = json.loads((ROOT/"i2/hooks/w1b.json").read_bytes())["kept"]


def check(hook):
    path = ROOT/hook["path"]
    src = path.read_text()
    old = hook["before"]
    if (src.count(old) != hook["matches"] or hook["matches"] != 1
            or src[:src.index(old)].count("\n")+1 != hook["line"]):
        raise ValueError("stale mutation "+hook["id"])
    mod = importlib.import_module("i2."+path.stem)
    exec(compile(src.replace(old, hook["after"]), path, "exec"), vars(mod))
    test = unittest.defaultTestLoader.loadTestsFromName(hook["assertion"])
    result = unittest.TestResult()
    test.run(result)
    if result.testsRun != 1 or result.errors or result.skipped or len(result.failures) != 1:
        print("MISSED", hook["id"], result.errors, result.failures)
        return False
    case, message = result.failures[0]
    reason = next(line for line in message.splitlines() if line.startswith("AssertionError"))
    print("KILLED", hook["id"], case.id(), reason[:150])
    return case.id() == hook["assertion"]


def main():
    if len(sys.argv) == 2:
        return int(not check(HOOKS[int(sys.argv[1])]))
    if not HOOKS or len({x["id"] for x in HOOKS}) != len(HOOKS):
        raise ValueError("invalid fragment")
    python = [sys.executable, "-I", "-B"]
    controls = [*python, "-c", "import sys, unittest; sys.path.insert(0,'.'); unittest.main(module=None)",
                "discover", "-s", "i2/tests/plan"]
    subprocess.run(controls, cwd=ROOT, check=True)
    missed = []
    for i, hook in enumerate(HOOKS):
        if subprocess.run([*python, __file__, str(i)], cwd=ROOT).returncode:
            missed.append(hook["id"])
    subprocess.run(controls, cwd=ROOT, check=True)
    print(len(HOOKS), "mutations, missed", missed)
    return int(bool(missed))


if __name__ == "__main__":
    sys.exit(main())
