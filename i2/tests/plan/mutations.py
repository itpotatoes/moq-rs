"""Run with python -I -B i2/tests/plan/mutations.py. Private, one-action source overlays."""
from importlib.machinery import SourceFileLoader
import json
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
HOOKS = [h for name in ("w1b", "w1")
         for h in json.loads((ROOT/f"i2/hooks/{name}.json").read_bytes())["kept"]]


def check(hook):
    path = ROOT/hook["path"]
    src = path.read_text()
    old = hook["before"]
    if (src.count(old) != hook["matches"] or hook["matches"] != 1
            or src[:src.index(old)].count("\n")+1 != hook["line"]):
        raise ValueError("stale mutation "+hook["id"])
    original = SourceFileLoader.get_code
    hits = []
    def overlay(loader, name):
        if Path(loader.path).resolve() == path:
            hits.append(name)
            return compile(src.replace(old, hook["after"]), path, "exec")
        return original(loader, name)

    with patch.object(SourceFileLoader, "get_code", overlay):
        test = unittest.defaultTestLoader.loadTestsFromName(hook["assertion"])
        result = unittest.TestResult()
        test.run(result)
    if len(hits) != 1 or result.testsRun != 1 or result.errors or result.skipped or not result.failures:
        print("MISSED", hook["id"], result.errors, result.failures)
        return False
    case, message = result.failures[0]
    reason = next(line for line in message.splitlines() if line.startswith("AssertionError"))
    print("KILLED", hook["id"], case.id(), reason[:150], flush=True)
    return all(getattr(t, "test_case", t).id() == hook["assertion"] for t, _ in result.failures)


def main():
    if len(sys.argv) == 2:
        return int(not check(HOOKS[int(sys.argv[1])]))
    if not HOOKS or len({x["id"] for x in HOOKS}) != len(HOOKS):
        raise ValueError("invalid fragment")
    python = [sys.executable, "-I", "-B"]
    def controls():
        for folder in ("plan", "contract"):
            subprocess.run([*python, "-c", "import sys, unittest; sys.path.insert(0,'.'); "
                            "sys.path.append('/usr/lib/python3/dist-packages'); unittest.main(module=None)",
                            "discover", "-s", "i2/tests/"+folder], cwd=ROOT, check=True)
    controls()
    missed = []
    for i, hook in enumerate(HOOKS):
        if subprocess.run([*python, __file__, str(i)], cwd=ROOT).returncode:
            missed.append(hook["id"])
    controls()
    print(len(HOOKS), "mutations, missed", missed)
    return int(bool(missed))


if __name__ == "__main__":
    sys.exit(main())
