from pathlib import Path
import json
import tempfile
import unittest

from i2.hook_merge import merge, ROOT
from i2.validity import FAMILIES


class Merge(unittest.TestCase):
    def test_registry(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root/"i1").mkdir()
            (root/"i2/hooks").mkdir(parents=True)
            (root/"HOOKS.md").write_text("Historic\n")
            index = root/"i1/hooks.json"
            index.write_text('{"kept":[]}')
            fragment = json.loads((ROOT/"i2/hooks/w1.json").read_text())
            item = fragment["kept"][0]
            fragment["kept"] = [item]
            source = root/item["path"]
            source.parent.mkdir(parents=True)
            source.write_text("a\nb\n"+item["before"])
            path = root/"i2/hooks/w1.json"
            path.write_text(json.dumps(fragment))
            self.assertEqual(merge(root), (0, 1))
            self.assertEqual(json.loads(index.read_text())["kept"][0]["line"], 3)
            self.assertEqual(merge(root, True), (0, 1))
            fragment["kept"].append(item)
            path.write_text(json.dumps(fragment))
            self.assertRaises(ValueError, merge, root)
            fragment["kept"].pop()
            path.write_text(json.dumps(fragment))
            source.write_text("")
            self.assertRaises(ValueError, merge, root)
            source.write_text(item["before"])
            item["dependency"]["check_class"] = "bad"
            path.write_text(json.dumps(fragment))
            self.assertRaises(ValueError, merge, root)

    def test_families(self):
        rows = json.loads((ROOT/"i2/hooks/w5.json").read_text())["kept"]
        classes = {row["id"]: row["dependency"]["check_class"] for row in rows}
        self.assertEqual({key: classes.get(key) for key in FAMILIES}, FAMILIES)
