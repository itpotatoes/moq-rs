"""Check the versioned register and compile/test one private overlay at a time."""
import json
import traceback
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]

# These assertions live in a local callback or a shared subTest method.
# Bind each to one test, one helper in that test file and the exact
# assertion line and reason in the register. Other helpers remain excluded.
TEST_CALLBACKS = {
    "i2.tests.plan.test_cursor.CursorTests.test_crash": "interrupted",
    "i2.tests.plan.test_cursor.CursorTests.test_serial": "locked",
    "i2.tests.capture.test_capture.Capture.test_native_ingress": "check",
    "i2.tests.link.test_saved.Saved.test_media": "media_stage",
    "i2.tests.analysis.test_cost.Costs.test_costs": "row",
    "i2.tests.analysis.test_pairs.Pairs.test_scoped": "check",
    "i2.tests.analysis.test_pairs.Pairs.test_roster": "check",
}


def failure_site(test, error):
    """Reject assertions from production, fixture helpers and unrelated tests."""
    exc, reason, tb = error
    if exc is not AssertionError:
        return None
    stack = [f for f in traceback.extract_tb(tb) if "/unittest/" not in f.filename]
    if not stack:
        return None
    last = stack[-1]
    path = Path(last.filename).resolve()
    if not path.is_relative_to(ROOT/"i2/tests"):
        return None
    target = test.id().split(" ", 1)[0]
    callback = TEST_CALLBACKS.get(target) == last.name
    if not last.name.startswith("test_") and not callback:
        return None
    method = target.split(".")[-1] if callback else last.name
    if target != ".".join((*path.relative_to(ROOT).with_suffix("").parts,
                            target.split(".")[-2], method)):
        return None
    message = str(reason).splitlines()[0] if str(reason) else ""
    # The order of a set repr varies across isolated Python interpreters.
    if " found in {" in message:
        message = message.split(" found in {")[0]+" found in set"
    if len(message) > 220:
        from hashlib import sha256
        message = message[:140]+" ... sha256="+sha256(message.encode()).hexdigest()
    return [target, f"{path.relative_to(ROOT)}:{last.lineno}", message]


def intended(hook, sites):
    return bool(sites and all(site and site[0] == hook["assertion"] for site in sites)
                and sites == hook.get("failure_sites"))


def isolated_test(hook, tests):
    """Install a one-module source overlay before importing the named test."""
    from importlib.abc import MetaPathFinder, SourceLoader
    from importlib.util import spec_from_file_location
    import unittest

    if hook:
        path = ROOT/hook["path"]
        source = path.read_text()
        matches = list(re.finditer(re.escape(hook["before"]), source))
        assert len(matches) == hook["matches"]
        match = matches[hook["occurrence"]]
        assert source.count("\n", 0, match.start())+1 == hook["line"]
        mutant = source[:match.start()]+hook["after"]+source[match.end():]
        assert mutant != source
        compile(mutant, str(path), "exec")
        name = ".".join(path.with_suffix("").relative_to(ROOT).parts).removesuffix(".__init__")

        class Overlay(MetaPathFinder, SourceLoader):
            loaded = False

            def find_spec(self, fullname, path_arg=None, target=None):
                if name == fullname:
                    return spec_from_file_location(name, path, loader=self)

            def get_filename(self, fullname):
                return str(path)

            def get_code(self, fullname):
                self.loaded = True
                return compile(mutant, str(path), "exec")

            def get_data(self, filename):
                raise OSError(filename)

        overlay = Overlay()
        sys.meta_path.insert(0, overlay)
    sys.path.insert(0, str(ROOT))
    suite = unittest.defaultTestLoader.loadTestsFromNames(tests)
    sites = []
    class Failures(unittest.TextTestResult):
        def addFailure(self, test, err):
            sites.append(failure_site(test, err))
            super().addFailure(test, err)

        def addSubTest(self, test, subtest, err):
            if err is not None:
                sites.append(failure_site(test, err))
            super().addSubTest(test, subtest, err)

    result = unittest.TextTestRunner(verbosity=2, resultclass=Failures).run(suite)
    if result.errors or result.skipped or result.testsRun != len(tests):
        return 2
    if hook:
        print("FAILURE_SITES", json.dumps(sites))
        if (not overlay.loaded or not result.failures or len(sites) != len(result.failures)
                or not intended(hook, sites)):
            return 2
        print("ASSERTION_KILL", tests[0])
        return 1
    return 0 if result.wasSuccessful() else 2


def python_batch(dest, rows):
    tests = sorted({r["assertion"] for r in rows})
    failed = []
    for h in [None, *rows, None]:
        name = h["id"] if h else ("restore-i2" if (dest/"clean-i2.log").exists() else "clean-i2")
        log = dest/(name+".log")
        with log.open("xb") as out:
            cmd = [sys.executable, "-I", "-B", __file__, "--overlay"]
            payload = [h, [h["assertion"]] if h else tests]
            rc = subprocess.run(cmd, input=json.dumps(payload).encode(), cwd=ROOT, stdout=out,
                                stderr=subprocess.STDOUT, timeout=480).returncode
        ok = (rc == 1 and "ASSERTION_KILL "+h["assertion"] in log.read_text()) if h else rc == 0
        print(name, "ok" if ok else "ERROR", flush=True)
        if not ok:
            failed.append(name)
    return failed


def run(dest, selected):
    doc = json.loads((ROOT/"i1/hooks.json").read_text())
    hooks = {h["id"]: h for h in doc["kept"]}
    assert len(hooks) == len(doc["kept"]) and set(selected) <= hooks.keys()
    dest.mkdir(mode=0o700)
    failed = []
    overlay = [hooks[n] for n in selected or hooks if "owner" in hooks[n]
               and hooks[n]["control_keys"] == "py"]
    if overlay:
        failed.extend(python_batch(dest, overlay))
    quinn = [n for n in selected or hooks if hooks[n].get("owner") == "W4"
             and hooks[n]["control_keys"] == "quinn"]
    if quinn:
        # The overlay edits the Python generator. Its assertion is in the
        # compiled probe against the generated dependency, outside unittest.
        with TemporaryDirectory(dir=ROOT/"target") as tmp, (dest/"quinn.log").open("xb") as out:
            cmd = [sys.executable, "-B", "-m", "i2.tests.capture.mutate", "quinn", *quinn]
            rc = subprocess.run(cmd, cwd=ROOT, env=dict(os.environ, CARGO_TARGET_DIR=tmp),
                                stdout=out, stderr=subprocess.STDOUT).returncode
            if rc or f"named assertion kills {len(quinn)} / {len(quinn)}" not in (dest/"quinn.log").read_text():
                failed.extend(quinn)
    def suite(h):
        if "owner" in h and h["path"].endswith(".py"):
            return "overlay"
        if h["id"] == "intfix_eligible":
            return "i2_reentry"
        if "owner" in h:
            if h["control_keys"] in ("w2_dispatch", "i2_proxy"):
                return h["control_keys"]
            if h["control_keys"] == "w2_role" or h["path"].startswith("skew-moq-spike/"):
                return "i2_role"
        ext = h["path"].split(".")[-1]
        return h["control_keys"] if h["control_keys"].startswith("lite_") else ext
    for group in ("rs", "py", "lite_control", "lite_role", "lite_py", "w2_dispatch", "i2_role", "i2_reentry", "i2_proxy"):
        language = "py" if group in ("py","lite_py") else "rs"
        batch = [hooks[n] for n in selected or hooks if suite(hooks[n])==group]
        if not batch:
            continue
        paths = {ROOT/h["path"] for h in batch}
        original = {p:p.read_text() for p in paths}
        with TemporaryDirectory(dir=dest) as tmp:
            env = dict(os.environ, TMPDIR=tmp, CARGO_TARGET_DIR=str(Path(tmp)/"target"),
                       CARGO_NET_OFFLINE="true", CARGO_INCREMENTAL="1", CARGO_PROFILE_TEST_DEBUG="0",
                       CARGO_PROFILE_DEV_DEBUG="0", CARGO_BUILD_JOBS=os.environ.get("CARGO_BUILD_JOBS", "6"))
            if group == "i2_reentry":
                # The ordinary all-arms prefix ends before the second add.
                # Run this control on the same re-entry fixture as its edit.
                env["I2_TEST_REENTRY"] = "1"
            previous = None
            for h in [None, *batch, None]:
                cmd = ["bwrap",*([] if group.startswith("lite_") else ["--unshare-net"]),"--ro-bind","/","/","--dev","/dev","--proc","/proc",
                       "--bind",tmp,tmp]
                edits = {previous: original[previous]} if previous else {}
                name = ("restore" if previous else "clean")+"-"+group
                if h:
                    name, path = h["id"], ROOT/h["path"]
                    source = original[path]
                    matches = list(re.finditer(re.escape(h["before"]),source))
                    assert len(matches) == h["matches"],name
                    m = matches[h["occurrence"]]
                    assert source.count("\n",0,m.start())+1 == h["line"],name
                    edits[path] = source[:m.start()]+h["after"]+source[m.end():]
                    assert edits[path] != source,name
                    previous = path
                for i,(p,s) in enumerate(edits.items()):
                    overlay = Path(tmp)/(name+str(i)+p.suffix)
                    overlay.write_text(s)
                    cmd += ["--ro-bind",str(overlay),str(p)]
                if language == "rs":
                    cmd += ["cargo","test","--offline","--locked","--features","i1"]
                    if group=="w2_dispatch":
                        cmd += ["-p","moq-transport","--test","i2_dispatch"]
                    elif group=="i2_proxy":
                        cmd += ["-p","skew-moq-spike","--bin","i2_proxy"]
                    elif group in ("lite_role", "i2_role", "i2_reentry"):
                        cmd += ["-p","skew-moq-spike","--bin","i1_role"]
                    elif group=="lite_control":
                        cmd += ["-p","moq-transport","--lib"]
                    else:
                        cmd += ["--lib"]
                        for crate in ("moq-native-ietf","moq-transport"):
                            if not h or (crate=="moq-native-ietf")==h["path"].startswith("moq-native"):
                                cmd += ["-p",crate]
                    if h:
                        cmd += [h["assertion"]]
                    cmd += ["--","--test-threads=1"]
                    if group in ("lite_control", "i2_role", "i2_reentry") and not h:
                        cmd += sorted({x["assertion"] for x in batch})
                else:
                    if group=="lite_py":
                        assert Path(env["I1_LITE_RECORDED"]).is_dir(), "set recorded attempt directory"
                    cmd += [sys.executable,"-I","-B","-c",
                            "import sys,unittest;sys.path.insert(0,'.');unittest.main(module=None,verbosity=2)"]
                    cmd += [h["assertion"]] if h else sorted({x["assertion"] for x in batch})
                log = dest/(name+".log")
                with log.open("xb") as out:
                    rc = subprocess.run(cmd,env=env,cwd=ROOT,stdout=out,stderr=subprocess.STDOUT,timeout=480).returncode
                data = log.read_text()
                if not h:
                    ok = rc==0 and ("test result: ok" in data if language=="rs" else "\nOK" in data)
                elif language=="rs":
                    crate = "quinn-proto" if h["path"].startswith("target/") else h["path"].split("/")[0]
                    ok = (rc!=0 and "Compiling "+crate+" " in data and "test result: FAILED" in data
                          and re.search(r"^test (?:\S+::)?"+h["assertion"]+r" \.\.\. FAILED$",data,re.M))
                else:
                    ok = (rc==1 and "FAIL: "+h["assertion"].split(".")[-1]+" " in data
                          and "AssertionError" in data and "\nERROR:" not in data)
                if h and not (h.get("failure_reason") and h.get("failure_at")):
                    # Uncalibrated historical assertions cannot count as current kills.
                    ok = False
                if h and h.get("failure_reason") and h.get("failure_at"):
                    site = h["failure_at"]
                    if language=="py":
                        path, line = site.split(":")[:2]
                        site = f'{path}", line {line},'
                    if language == "rs":
                        # An intentionally panicking child can precede the
                        # assertion on its JoinHandle. Require the last panic.
                        panics = re.findall(r"panicked at ([^\n]+:\d+:\d+):\n([^\n]+)", data)
                        ok = bool(ok and panics and panics[-1] == (site, h["failure_reason"])
                                  and not re.search(r"^error\[E", data, re.M))
                    else:
                        ok = ok and site in data and h["failure_reason"] in data
                print(name, "ok" if ok else "ERROR", h["assertion"] if h else "",flush=True)
                if not ok:
                    failed.append(name)
                    if not h:
                        break
        assert all(p.read_text()==s for p,s in original.items())
    return bool(failed)


if __name__ == "__main__":
    if sys.argv[1] == "--overlay":
        sys.exit(isolated_test(*json.load(sys.stdin)))
    sys.exit(run(Path(sys.argv[1]).resolve(),sys.argv[2:]))
