"""Named assertion controls. Rust edits only a fresh private git archive."""
from importlib import import_module
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[3]


def python(item):
    name = item["path"][:-3].replace("/", ".")
    module = import_module(name)
    clean = Path(module.__file__).read_text()
    assert clean.count(item["before"]) == 1
    for control in ("clean", "mutant", "restored"):
        source = clean.replace(item["before"], item["after"]) if control == "mutant" else clean
        exec(compile(source, module.__file__, "exec"), vars(module))
        result = unittest.TestResult()
        unittest.defaultTestLoader.loadTestsFromName(item["assertion"]).run(result)
        if result.errors or len(result.failures) != int(control == "mutant"):
            print(item["id"], control, result.errors, result.failures)
            return False
    return True


def rust(items):
    # TMPDIR and CARGO_TARGET_DIR are provided by the builder.
    with tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"]) as private:
        dest = Path(private)
        archive = subprocess.Popen(["git", "archive", "HEAD"], cwd=ROOT, stdout=subprocess.PIPE)
        subprocess.run(["tar", "-x", "-C", private], stdin=archive.stdout, check=True)
        assert archive.wait() == 0
        for cmd in [["a6_prepare.py"], ["-c", "from i1.quinn_delta import prepare; prepare()"],
                    ["-m", "i2.capture.quinn", "apply"]]:
            subprocess.run([sys.executable, "-B", *cmd], cwd=dest, check=True)
        for item in items:
            path = dest/item["path"]
            source = path.read_text()
            assert source == (ROOT/item["path"]).read_text() and source.count(item["before"]) == 1
            package = item["path"].split("/")[0]
            flags = ["--bin", "i1_role"] if package == "skew-moq-spike" else ["--lib"]
            cmd = ["cargo", "test", "--offline", "--locked", "--features", "i1", "-p", package,
                   *flags, item["assertion"], "--", "--exact"]
            for control in ("clean", "mutant", "restored"):
                mutant = control == "mutant"
                if control != "clean":
                    path.write_text(source.replace(item["before"], item["after"]) if mutant else source)
                p = subprocess.run(cmd, cwd=dest, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
                marker = "test "+item["assertion"]+" ... "+("FAILED" if mutant else "ok")
                if marker not in p.stdout or bool(p.returncode) != mutant:
                    path.write_text(source)
                    print(item["id"], control, p.stdout[-2400:], flush=True)
                    yield False
                    break
            else:
                print(item["id"], "clean killed restored", flush=True)
                yield True


def dependency(items):
    target = Path(os.environ["CARGO_TARGET_DIR"])/"debug"
    with tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"]) as private:
        dest = Path(private)
        archive = subprocess.Popen(["git", "archive", "HEAD"], cwd=ROOT, stdout=subprocess.PIPE)
        subprocess.run(["tar", "-x", "-C", private], stdin=archive.stdout, check=True)
        assert archive.wait() == 0
        def run(*args):
            subprocess.run(args, cwd=dest, check=True)
        run(sys.executable, "-B", "a6_prepare.py")
        run(sys.executable, "-B", "-c", "from i1.quinn_delta import prepare; prepare()")
        for item in items:
            path = dest/item["path"]
            source = path.read_text()
            assert source == (ROOT/item["path"]).read_text() and source.count(item["before"]) == 1
            ok = True
            for control in ("clean", "mutant", "restored"):
                mutant = control == "mutant"
                path.write_text(source.replace(item["before"], item["after"]) if mutant else source)
                run(sys.executable, "-B", "-m", "i2.capture.quinn", "apply")
                run("cargo", "build", "--offline", "--locked", "-p", "quinn-proto")
                run("rustc", "--edition", "2021", "-L", "dependency="+str(target/"deps"),
                    "--extern", "quinn_proto="+str(target/"libquinn_proto.rlib"),
                    "--extern", "rustls="+str(next((target/"deps").glob("librustls-*.rlib"))),
                    "i2/tests/capture/probe.rs", "-o", "probe")
                p = subprocess.run([dest/"probe"], cwd=dest, capture_output=True, text=True)
                if mutant:
                    ok &= p.returncode != 0 and "panicked at i2/tests/capture/probe.rs" in p.stderr
                    print(p.stderr)
                else:
                    ok &= p.returncode == 0
                run(sys.executable, "-B", "-m", "i2.capture.quinn", "restore")
            print(item["id"], "clean killed restored" if ok else "unexpected probe result", flush=True)
            yield ok


if __name__ == "__main__":
    items = json.loads((ROOT/"i2/hooks/w4.json").read_text())["kept"]
    selected = [x for x in items if x["control_keys"] == sys.argv[1] and
                (len(sys.argv) < 3 or x["id"] in sys.argv[2:])]
    assert selected
    passed = []
    if sys.argv[1] == "rust":
        passed = list(rust(selected))
    elif sys.argv[1] == "quinn":
        passed = list(dependency(selected))
    else:
        for row in selected:
            passed.append(python(row))
            if passed[-1]:
                print(row["id"], "clean killed restored")
    print("named assertion kills", sum(passed), "/", len(selected))
    sys.exit(0 if all(passed) else 1)
