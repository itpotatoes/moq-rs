"""Run I1 offline checks only. Invoke with the pinned interpreter and -I -B."""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

if __name__ == "__main__":
    from i1.pins import verify
    verify()
    tests = unittest.defaultTestLoader.loadTestsFromNames(["i1.test_"+sys.argv[1]])
    if not tests.countTestCases() or not unittest.TextTestRunner(verbosity=2).run(tests).wasSuccessful():
        sys.exit(1)
    if sys.argv[1] == "plan" and len(sys.argv) == 3:
        from i1.test_plan import sample
        sample(Path(sys.argv[2]))
