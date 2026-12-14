"""Check the versioned register and compile/test one private overlay at a time."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]


def run(dest, selected):
    doc = json.loads((ROOT/"i1/hooks.json").read_text())
    hooks = {h["id"]: h for h in doc["kept"]}
    assert len(hooks) == len(doc["kept"]) and set(selected) <= hooks.keys()
    dest.mkdir(mode=0o700)
    failed = []
    def suite(h):
        ext = h["path"].split(".")[-1]
        return h["control_keys"] if h["control_keys"].startswith("lite_") else ext
    for group in ("rs", "py", "lite_control", "lite_role", "lite_py"):
        language = "py" if group in ("py","lite_py") else "rs"
        batch = [hooks[n] for n in selected or hooks if suite(hooks[n])==group]
        if not batch:
            continue
        paths = {ROOT/h["path"] for h in batch}
        original = {p:p.read_text() for p in paths}
        with TemporaryDirectory(dir=dest) as tmp:
            env = dict(os.environ, TMPDIR=tmp, CARGO_TARGET_DIR=str(Path(tmp)/"target"),
                       CARGO_NET_OFFLINE="true", CARGO_INCREMENTAL="1", CARGO_PROFILE_TEST_DEBUG="0",
                       CARGO_PROFILE_DEV_DEBUG="0", CARGO_BUILD_JOBS="8")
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
                    if group=="lite_role":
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
                    if group=="lite_control" and not h:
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
                if h and h.get("failure_reason"):
                    site = h["failure_at"]
                    if language=="py":
                        path, line = site.split(":")[:2]
                        site = f'{path}", line {line},'
                    ok = ok and site in data and h["failure_reason"] in data
                print(name, "ok" if ok else "ERROR", h["assertion"] if h else "",flush=True)
                if not ok:
                    failed.append(name)
                    if not h:
                        break
        assert all(p.read_text()==s for p,s in original.items())
    return bool(failed)


if __name__ == "__main__":
    sys.exit(run(Path(sys.argv[1]).resolve(),sys.argv[2:]))
