"""Build only the two libtest executables. No normal binary can be supplied."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from i1.pins import REPO

TESTS = {"i1_role": "i2_glue::joined::participant", "i2_proxy": "release::joined::participant"}


def binaries():
    args = ["cargo", "test", "--locked", "--offline", "-p", "skew-moq-spike",
            "--features", "i2-offline", "--bin", "i1_role", "--bin", "i2_proxy",
            "--no-run", "--message-format=json-render-diagnostics"]
    build = subprocess.check_output(args, cwd=REPO, env=dict(os.environ, CARGO_TARGET_DIR=str(REPO/"target")))
    paths = {}
    for row in map(json.loads, build.splitlines()):
        if row.get("executable") and row["profile"]["test"]:
            name, path = row["target"]["name"], Path(row["executable"])
            if name in TESTS and path.resolve().is_relative_to(REPO/"target/debug/deps"):
                registered = subprocess.check_output([path, "--ignored", "--exact", "--list", TESTS[name]])
                if (TESTS[name]+": test").encode() in registered.splitlines():
                    paths[name] = str(path)
    if set(paths) != set(TESTS):
        raise RuntimeError("missing joined Rust test executable(s) " + str(sorted(set(TESTS)-paths.keys())))
    return paths


def main():
    folder = Path(tempfile.mkdtemp(prefix="joined-", dir=os.environ["TMPDIR"])).resolve()
    print("Joined evidence", folder, flush=True)
    (folder/"binaries.json").write_text(json.dumps(binaries()))
    os.environ["I2_W8_JOINED"] = str(folder)
    unittest.main(module="i2.tests.joined.test_joined", verbosity=2, argv=sys.argv)


if __name__ == "__main__":
    main()
