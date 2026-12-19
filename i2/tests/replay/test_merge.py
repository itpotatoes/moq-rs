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
            source.write_text("a = 1\nb = 1\nx = "+item["before"]+"\n")
            tests = root/"i2/tests/contract"
            tests.mkdir(parents=True)
            (tests/"test_contract.py").write_text((ROOT/"i2/tests/contract/test_contract.py").read_text())
            path = root/"i2/hooks/w1.json"
            path.write_text(json.dumps(dict(fragment, kept=[item, dict(item, after="False")])))
            self.assertRaises(ValueError, merge, root)
            path.write_text(json.dumps(fragment))
            self.assertEqual(merge(root), (0, 1))
            self.assertEqual(json.loads(index.read_text())["kept"][0]["line"], 3)
            self.assertEqual(merge(root, True), (0, 1))
            fragment["kept"].append(dict(item, after="False"))
            path.write_text(json.dumps(fragment))
            self.assertRaises(ValueError, merge, root)
            fragment["kept"].pop()
            path.write_text(json.dumps(fragment))
            source.write_text("")
            self.assertRaises(ValueError, merge, root)
            source.write_text("x = "+item["before"])
            item["dependency"]["check_class"] = "bad"
            path.write_text(json.dumps(fragment))
            self.assertRaises(ValueError, merge, root)

    def test_integrity(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root/"i1").mkdir()
            (root/"i2/hooks").mkdir(parents=True)
            (root/"HOOKS.md").write_text("Historic\n")
            index = root/"i1/hooks.json"
            fragment = root/"i2/hooks/w5.json"
            site = root/"site.py"
            item = json.loads((ROOT/"i2/hooks/w5.json").read_text())["kept"][0]
            item.update(path="site.py", before="x = 5", after="x = 4",
                        assertion="i2.tests.test_site.Sample.test_site")
            (root/"i2/tests").mkdir()
            (root/"i2/tests/test_site.py").write_text("class Sample:\n    def test_site(self): pass\n")
            old = dict(item, id="old", before="z = 1", after="z = 2")
            index.write_text(json.dumps(dict(kept=[old], deferred=[dict(id="C2")])))
            def put(*items):
                fragment.write_text(json.dumps(dict(version="mv.i2.hooks.1", owner="W5", kept=items)))
            put(item)
            source = "x = 5\ny = 6\nz = 1\n"
            site.write_text(source)
            self.assertEqual(merge(root), (1, 1))
            data = json.loads(index.read_text())
            other = dict(item, before="y = 6")
            for rows in ([other], [item, dict(item, id="clone")], [item, dict(other, id="C2")],
                         [item, dict(other, id="bad", assertion="i2.tests.test_site.Sample.test_fake")]):
                put(*rows)
                self.assertRaises(ValueError, merge, root)
            put(item)
            site.write_text("# "+source)
            self.assertRaises(ValueError, merge, root)
            site.write_text(source)
            for rows in (data["kept"][1:], data["kept"]+[data["kept"][-1]]):
                index.write_text(json.dumps(dict(data, kept=rows)))
                self.assertRaises(ValueError, merge, root)

    def test_failure_origin(self):
        import sys
        from types import SimpleNamespace
        target = SimpleNamespace(id=lambda: "i2.tests.replay.test_merge.Merge.test_failure_origin")
        from i1.hooks import failure_site, intended
        def production():
            raise AssertionError("inside production")
        try:
            production()
        except AssertionError:
            self.assertIsNone(failure_site(SimpleNamespace(id=lambda: "i2.tests.replay.test_merge.Merge.production"), sys.exc_info()))
        try:
            self.assertTrue(False)
        except AssertionError:
            site = failure_site(target, sys.exc_info())
        self.assertIsNotNone(site)
        spec = dict(assertion=target.id(), failure_sites=[site])
        self.assertTrue(intended(spec, [site]))
        self.assertFalse(intended(spec, [[site[0], site[1], "wrong reason"]]))
        self.assertFalse(intended(spec, [[site[0], "other:1", site[2]]]))

    def test_families(self):
        rows = json.loads((ROOT/"i2/hooks/w5.json").read_text())["kept"]
        classes = {row["id"]: row["dependency"]["check_class"] for row in rows}
        self.assertEqual({key: classes.get(key) for key in FAMILIES}, FAMILIES)

    def test_reviewed_changes(self):
        from i2.hook_merge import MIGRATIONS, RETIREMENTS, fingerprint, migrate
        data = json.loads((ROOT/"i1/hooks.json").read_text())
        old = [h for h in data["kept"] if "owner" not in h]
        prior = {h["id"]: h for h in data["kept"] if "owner" in h}
        first = migrate(data, old, prior)
        history = data["i2_migration_history"]
        self.assertEqual(set(history), set(MIGRATIONS))
        for key, (before, after, _) in MIGRATIONS.items():
            original = history[key]["original"]
            self.assertEqual(fingerprint([original], []), before)
            if first:
                self.assertEqual(original.get("owner"), prior.get(key, {}).get("owner"))
            elif key in prior:
                self.assertEqual(fingerprint([prior[key]], []), after)
                bad = dict(prior, **{key: dict(prior[key], occurrence=999)})
                self.assertRaises(ValueError, migrate, data, old, bad)
            elif key in RETIREMENTS:
                self.assertRaises(ValueError, migrate, data, old, dict(prior, **{key: original}))
        if first:
            # A second merge needs the reviewed replacement rows from both branches.
            self.assertRaises(ValueError, migrate, data, old, prior)
            return
        self.assertTrue(RETIREMENTS.keys().isdisjoint(prior))
        self.assertFalse(migrate(data, old, prior))
        prior["int2a_caps"]["failure_sites"][0][1] = "unreviewed:1"
        self.assertRaises(ValueError, migrate, data, old, prior)

    def test_s3_transition(self):
        from i2.hook_merge import S3_BASE, S3_ORIGINS, fingerprint, migrate
        data = json.loads((ROOT/"i1/hooks.json").read_text())
        old = [h for h in data["kept"] if "owner" not in h]
        current = {h["id"]: h for h in data["kept"] if "owner" in h}
        history = data["i2_migration_history"]
        original = {key: history[key]["original"] for key in S3_ORIGINS}
        prior = {k: original.get(k, h) for k, h in current.items() if "_s3_" not in k}
        self.assertEqual(fingerprint(old + list(prior.values()), data["deferred"]), S3_BASE)
        entering = dict(data, inventory_sha256=S3_BASE, i2_migration_history={
            k: h for k, h in history.items() if k not in S3_ORIGINS})
        stale = dict(prior, w3_tasks=current["w3_tasks"])
        self.assertRaises(ValueError, migrate, entering, old, stale)
        self.assertTrue(migrate(entering, old, prior))
        self.assertEqual(entering["i2_migration_history"], history)
        self.assertRaises(ValueError, migrate, entering, old, prior)
        self.assertFalse(migrate(data, old, current))
        self.assertRaises(ValueError, migrate, data, old, dict(current, **original))
        for key, origin in S3_ORIGINS.items():
            field = "measured_at_"+origin
            measured = history[key].pop(field)
            self.assertRaises(ValueError, migrate, data, old, current)
            history[key][field] = measured
        history["w3_tasks"]["original"]["before"] = "unreviewed"
        self.assertRaises(ValueError, migrate, data, old, current)
