"""Freeze-inventory generator on temporary roots only. No final pin is produced."""
import os
from pathlib import Path
import shutil
import subprocess
import unittest

from i1.common import decode
from i2.entry import freeze
from i2.tests.entry.support import root


def git(base, *args):
    return subprocess.run(["git", "-C", str(base), "-c", "user.name=fixture", "-c", "user.email=fixture@invalid",
                           *args], check=True, capture_output=True, timeout=60).stdout.decode().strip()


def tree(base):
    """A synthetic committed checkout with every top-level file, two
    participant executables, one preparation and the SUB lock review."""
    files = [("i2/a.py", b"x=1\n"), ("i2/sub/b.rs", b"fn f(){}\n"), ("i1/c.json", b"{}\n"),
             ("i2/target/skip.py", b"skip\n"), (".gitignore", b"target/\n__pycache__/\nignored.json\n")]
    files += [(name, name.encode()+b"\n") for name in freeze.TOP]
    for rel, data in files:
        p = base/rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    git(base, "init", "-q")
    git(base, "add", "-A")
    git(base, "commit", "-q", "-m", "fixture")
    exes = {}
    for name in freeze.EXECUTABLES:
        exe = base/"target"/"release"/name
        exe.parent.mkdir(parents=True, exist_ok=True)
        exe.write_bytes(b"\x7fELF"+name.encode())
        exe.chmod(0o755)
        exes[name] = exe
    prep = base/"target"/"quinn"
    (prep/"src").mkdir(parents=True)
    (prep/"src"/"lib.rs").write_bytes(b"// prepared\n")
    review = base/"review.json"
    review.write_bytes(b"{}\n")
    return dict(commands=["cargo build --offline --locked"], features=["i1"], executables=exes,
                preparations={"quinn": prep}, reviews={"sub_lock": review}, toolchain={"rustc": "x", "cargo": "y"},
                git_head=git(base, "rev-parse", "HEAD"), folders=("i1", "i2"))


class Freeze(unittest.TestCase):
    def setUp(self):
        self.root = root()
        self.addCleanup(shutil.rmtree, self.root)
        self.args = tree(self.root)
        self.out = self.root/"freeze.json"

    def test_generate_verify(self):
        try:
            sha = freeze.generate(self.root, self.out, **self.args)
        except ValueError as exc:
            self.fail("a complete candidate was refused: "+str(exc).split(" ")[0])
        doc = decode(self.out.read_bytes())
        self.assertEqual(set(doc["files"]), {"i2/a.py", "i2/sub/b.rs", "i1/c.json", *freeze.TOP})
        self.assertNotIn(sha, self.out.read_text())
        self.assertEqual((self.root/"freeze.json.sha256").read_text(), sha+"\n")
        self.assertEqual(set(doc["executables"]), set(freeze.EXECUTABLES))
        self.assertEqual(sorted(doc["design"]), sorted(p.name for p in __import__("i2.pins").pins.FIXED))
        self.assertEqual(len(doc["interpreter"].get("sha256", "")), 64, "the interpreter bytes are not bound")
        self.assertEqual(freeze.verify(self.out, sha, root=self.root, **self.args), sha)

    def test_verify_keeps_existing_files(self):
        """LD F5: verification writes and removes nothing, also next to the inventory."""
        sha = freeze.generate(self.root, self.out, **self.args)
        sentinels = [self.root/"freeze.json.verify", self.root/"freeze.json.verify.sha256"]
        for p in sentinels:
            p.write_bytes(b"preexisting")
        before = sorted(self.root.rglob("*"))
        freeze.verify(self.out, sha, root=self.root, **self.args)
        self.assertTrue(all(p.exists() and p.read_bytes() == b"preexisting" for p in sentinels),
                        "verification removed a file")
        self.assertEqual(sorted(self.root.rglob("*")), before)

    def test_drift(self):
        sha = freeze.generate(self.root, self.out, **self.args)
        for path in (self.root/"target/quinn/src/lib.rs", self.root/"target/release/i1_role"):
            with self.subTest(path.name):
                old = path.read_bytes()
                path.write_bytes(old+b"#")
                with self.assertRaisesRegex(ValueError, "freeze drift"):
                    freeze.verify(self.out, sha, root=self.root, **self.args)
                path.write_bytes(old)
        source = self.root/"i2/a.py"
        source.write_bytes(b"x=2\n")
        with self.assertRaisesRegex(ValueError, "uncommitted or untracked source"):
            freeze.verify(self.out, sha, root=self.root, **self.args)
        source.write_bytes(b"x=1\n")
        freeze.verify(self.out, sha, root=self.root, **self.args)
        with self.assertRaisesRegex(ValueError, "inventory digest"):
            freeze.verify(self.out, "0"*64, root=self.root, **self.args)

    def test_rejects_links(self):
        """A committed directory link is neither followed by the scan nor shown
        by Git as a change: only the link check refuses it (LD F17)."""
        os.symlink(self.root/"i2/sub", self.root/"i2/linked")
        git(self.root, "add", "i2/linked")
        git(self.root, "commit", "-q", "-m", "link")
        args = dict(self.args, git_head=git(self.root, "rev-parse", "HEAD"))
        with self.assertRaisesRegex(ValueError, "linked source"):
            freeze.generate(self.root, self.out, **args)
        self.assertFalse(self.out.exists())
        os.symlink(self.root/"i2/a.py", self.root/"i2/link.py")
        with self.assertRaisesRegex(ValueError, "linked source"):
            freeze.generate(self.root, self.out, **args)

    def test_rejects_inside(self):
        for inside in ("i2/freeze.json", "target/quinn/freeze.json"):
            with self.subTest(inside):
                base = root()
                self.addCleanup(shutil.rmtree, base)
                args = tree(base)
                with self.assertRaisesRegex(ValueError, "inventory inside a scanned folder"):
                    freeze.generate(base, base/inside, **args)

    def test_rejects_executable(self):
        self.args["executables"]["i1_role"].chmod(0o644)
        with self.assertRaisesRegex(ValueError, "executable"):
            freeze.generate(self.root, self.out, **self.args)
        self.assertFalse(self.out.exists())

    def test_incomplete(self):
        """LD F13: an incomplete candidate is never certified."""
        cases = dict(
            executables=(dict(executables={"i1_role": self.args["executables"]["i1_role"]}), "participant executables"),
            preparations=(dict(preparations={}), "feature preparations"),
            sub_lock=(dict(reviews={}), "reviewed SUB start lock"),
            toolchain=(dict(toolchain={"rustc": "x"}), "toolchain"),
            git=(dict(git_head="0"*40), "git head"))
        for name, (change, reason) in cases.items():
            with self.subTest(name), self.assertRaisesRegex(ValueError, reason):
                freeze.generate(self.root, self.out, **dict(self.args, **change))
        (self.root/"i2/scratch.json").write_text("{}")          # untracked: both checks refuse
        with self.assertRaises(ValueError):
            freeze.generate(self.root, self.out, **self.args)
        (self.root/"i2/scratch.json").unlink()
        (self.root/"i2/ignored.json").write_text("{}")         # ignored by Git, still scanned
        with self.assertRaisesRegex(ValueError, "untracked source"):
            freeze.generate(self.root, self.out, **self.args)
        (self.root/"i2/ignored.json").unlink()
        (self.root/"i2/a.py").write_bytes(b"x=2\n")            # modified, not committed
        with self.assertRaisesRegex(ValueError, "uncommitted or untracked source"):
            freeze.generate(self.root, self.out, **self.args)
        (self.root/"i2/a.py").write_bytes(b"x=1\n")
        git(self.root, "rm", "-q", "Cargo.lock")
        git(self.root, "commit", "-q", "-m", "drop lock")
        with self.assertRaisesRegex(ValueError, "top-level file Cargo.lock"):
            freeze.generate(self.root, self.out, **dict(self.args, git_head=git(self.root, "rev-parse", "HEAD")))
        self.assertFalse(self.out.exists())

    def test_features_canonical(self):
        """LD F13: features are a set; their order never changes the digest."""
        a = freeze.inventory(self.root, self.out, **dict(self.args, features=["i1", "i2-offline"]))
        b = freeze.inventory(self.root, self.out, **dict(self.args, features=["i2-offline", "i1"]))
        self.assertTrue(a == b, "the feature order changed the inventory")
        with self.assertRaisesRegex(ValueError, "features"):
            freeze.inventory(self.root, self.out, **dict(self.args, features=["i1", "i1"]))

    def test_exclusive(self):
        freeze.generate(self.root, self.out, **self.args)
        with self.assertRaises(FileExistsError):
            freeze.generate(self.root, self.out, **self.args)


if __name__ == "__main__":
    unittest.main()
