"""Freeze-inventory generator on temporary roots only. No final pin is produced."""
import os
from pathlib import Path
import shutil
import unittest

from i1.common import decode
from i2.entry import freeze
from i2.tests.entry.support import root


def tree(base):
    for rel, data in (("i2/a.py", b"x=1\n"), ("i2/sub/b.rs", b"fn f(){}\n"), ("i1/c.json", b"{}\n"),
                      ("i2/target/skip.py", b"skip\n"), ("Cargo.lock", b"lock\n")):
        p = base/rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    exe = base/"target"/"release"/"role"
    exe.parent.mkdir(parents=True)
    exe.write_bytes(b"\x7fELF")
    exe.chmod(0o755)
    prep = base/"target"/"quinn"
    (prep/"src").mkdir(parents=True)
    (prep/"src"/"lib.rs").write_bytes(b"// prepared\n")
    review = base/"review.json"
    review.write_bytes(b"{}\n")
    return dict(commands=["cargo build --offline --locked"], features=["i1"], executables={"role": exe},
                preparations={"quinn": prep}, reviews={"r1": review}, toolchain={"rustc": "x"},
                git={"commit": "0"*40}, folders=("i1", "i2"))


class Freeze(unittest.TestCase):
    def setUp(self):
        self.root = root()
        self.addCleanup(shutil.rmtree, self.root)
        self.args = tree(self.root)
        self.out = self.root/"freeze.json"

    def test_generate_verify(self):
        sha = freeze.generate(self.root, self.out, **self.args)
        doc = decode(self.out.read_bytes())
        self.assertEqual(set(doc["files"]), {"i2/a.py", "i2/sub/b.rs", "i1/c.json", "Cargo.lock"})
        self.assertNotIn(sha, self.out.read_text())
        self.assertEqual((self.root/"freeze.json.sha256").read_text(), sha+"\n")
        self.assertEqual(freeze.verify(self.out, sha, root=self.root, **self.args), sha)

    def test_drift(self):
        sha = freeze.generate(self.root, self.out, **self.args)
        for path in (self.root/"i2/a.py", self.root/"target/quinn/src/lib.rs", self.root/"target/release/role"):
            with self.subTest(path.name):
                old = path.read_bytes()
                path.write_bytes(old+b"#")
                with self.assertRaisesRegex(ValueError, "freeze drift"):
                    freeze.verify(self.out, sha, root=self.root, **self.args)
                path.write_bytes(old)
        freeze.verify(self.out, sha, root=self.root, **self.args)
        with self.assertRaisesRegex(ValueError, "inventory digest"):
            freeze.verify(self.out, "0"*64, root=self.root, **self.args)

    def test_rejects(self):
        os.symlink(self.root/"i2/a.py", self.root/"i2/link.py")
        with self.assertRaisesRegex(ValueError, "linked source"):
            freeze.generate(self.root, self.out, **self.args)
        os.unlink(self.root/"i2/link.py")
        with self.assertRaisesRegex(ValueError, "inventory inside a scanned folder"):
            freeze.generate(self.root, self.root/"i2/freeze.json", **self.args)
        self.args["executables"]["role"].chmod(0o644)
        with self.assertRaisesRegex(ValueError, "executable"):
            freeze.generate(self.root, self.out, **self.args)
        self.assertFalse(self.out.exists())

    def test_exclusive(self):
        freeze.generate(self.root, self.out, **self.args)
        with self.assertRaises(FileExistsError):
            freeze.generate(self.root, self.out, **self.args)


if __name__ == "__main__":
    unittest.main()
