"""R1b regressions and positive controls on fresh recordings. No journal writes."""
from contextlib import redirect_stdout
from copy import deepcopy
from functools import lru_cache
import io
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

import check
from fixture import HEADER, SEED, digest
from test_fix1 import one, tick


@lru_cache(None)
def recording(name):
    return check.load(RUNS / name)[:2]


def picture(logs, i, kind="forward", role="relay", viewer="v0"):
    return one(logs, role, kind, viewer=viewer, track="pc.base", group=i)


def writer(logs, role="relay", viewer="v0"):
    return one(logs, role, "task", work="forward", viewer=viewer, id="pc.base")


def send_tick(logs, i, role="relay", viewer="v0"):
    return one(logs, role, "forward", track="tick", object=i, viewer=viewer)


class Replay(unittest.TestCase):
    def fresh(self, name="on3_fixed"):
        self.plan, self.logs = deepcopy(recording(name))
        return self.logs

    def accept(self):
        return check.audit(self.plan, self.logs, self.plan["controls"])[0]

    def reject(self, reason):
        with self.assertRaisesRegex(ValueError, reason):
            self.accept()

    def test_a_origin_after_generated(self):
        logs = self.fresh("on1")
        for role, rows in logs.items():
            for r in rows:
                if r.get("track") == "pc.base" and r.get("group") == 29:
                    for k in r:
                        if k.endswith("_us") and k not in ("t0_us", "timeout_us") and r[k] is not None:
                            r[k] += 360000
                    if r["kind"] == "receipt":
                        one(logs, role, "task", work="receive", id=r["stream"])["at_us"] += 360000
        f = picture(logs, 29, role="shared", viewer="shared")
        g = one(logs, "shared", "generated", track="pc.base", seq=29)
        self.assertGreater(f["written_us"] - g["at_us"], f["timeout_us"])
        self.reject("publisher origin")

    def test_a_entry_after_expiry(self):
        r = one(self.fresh("expiry1"), "relay", "wait_expired")
        r["entered_us"] = r["at_us"] + 10000
        self.reject("expire before admission")

    def test_b_interleaved_tick_headers(self):
        logs = self.fresh()
        end = tick(logs, 3)["receipt_us"] + 150000
        for i in range(3, 24):
            r = tick(logs, i)
            if r["receipt_us"] > end:
                break
            r.update(receipt_us=end+i, at_us=end+i+1)
            tick(logs, i, kind="validated")["at_us"] = end+i+2
        self.assertGreater(tick(logs, 3)["receipt_us"], tick(logs, 4)["origin_us"])
        self.reject("persistent tick order")

    def test_b_log_before_next_write_and_header(self):
        for src, dst, viewer in (("shared", "relay", "shared"), ("relay", "v0", "v0")):
            logs = self.fresh()
            send_tick(logs, 3, src, viewer)["at_us"] = send_tick(logs, 4, src, viewer)["write_started_us"] + 1
            self.reject("persistent tick order")
            logs = self.fresh()
            r = tick(logs, 3, dst)
            r["at_us"] = tick(logs, 4, dst)["origin_us"] + 1
            if dst == "v0":
                tick(logs, 3, kind="validated")["at_us"] = r["at_us"]
            self.reject("persistent tick order")

    def test_b_relay_publication(self):
        logs = self.fresh()
        r = tick(logs, 3, "relay")
        r["at_us"] = tick(logs, 3)["at_us"] + 3000
        self.reject("before ingress")
        # Isolate each final-chunk bound, while allowing the other to pass.
        for viewer_first in (False, True):
            logs = self.fresh("on1")
            f, receipt = send_tick(logs, 3), tick(logs, 3)
            ingress = tick(logs, 3, "relay")
            if viewer_first:
                ingress["at_us"] = receipt["receipt_us"] + 1
                f["written_us"] = f["at_us"] = ingress["at_us"]
            else:
                ingress["at_us"] = f["written_us"] + 1
                self.assertGreaterEqual(receipt["receipt_us"], ingress["at_us"])
            self.reject("before ingress")

    def test_c_two_live_base_permits(self):
        logs = self.fresh()
        a, b = picture(logs, 0), picture(logs, 1)
        for r in (a, picture(logs, 0, "release")):
            r["at_us"] += 40000
        a["written_us"] += 40000
        r = picture(logs, 0, "receipt", "v0")
        r["receipt_us"] += 40000
        r["at_us"] += 40000
        one(logs, "v0", "task", work="receive", id=r["stream"])["at_us"] += 40000
        picture(logs, 0, "validated", "v0")["at_us"] += 40000
        self.assertTrue(a["admitted_us"] < b["admitted_us"] < a["written_us"])
        self.assertEqual(a["bytes"] + b["bytes"], 29168)
        self.reject("overlapping visual charges")

    def test_c_inflated_snapshot_and_transition_tampering(self):
        logs = self.fresh()
        for kind in ("forward", "release"):
            picture(logs, 0, kind)["gate"]["outstanding"] = 24000
        self.reject("limiter balance")
        for field, value in (("release_seq", 1), ("remaining", 20000), ("released_us", 0)):
            picture(self.fresh(), 0, "release")[field] = value
            self.reject("limiter|unlock")

    def test_d_premature_task_records(self):
        for role, viewer, work in (("shared", "shared", "forward"), ("relay", "v0", "forward"),
                                   ("v0", "v0", "validate")):
            task = one(self.fresh(), role, "task", work=work, viewer=viewer, id="pc.base")
            task["at_us"] = self.plan["t0_us"] + 1100000
            self.reject("completed before")
        logs = self.fresh()
        close = one(logs, "shared", "producer_close", track="pc.base")
        close["at_us"] = self.plan["t0_us"] + 1449999
        self.reject("premature producer")
        logs["shared"].remove(close)
        self.reject("closure coverage")

    def test_e_resets_rejected_and_never_counted_locally(self):
        for arm in ("reset_up", "reset_down", "control_e"):
            logs = self.fresh(arm)
            self.reject("partial visual reset")
            for role, viewer in (("shared", "shared"), ("relay", "v0")):
                task = writer(logs, role, viewer)
                self.assertEqual((task["delivery_timeouts"], task["delivery_timeout_resets"]), (0, 0))
                if arm == "reset_down" and role == "shared":
                    continue
                reset = one(logs, role, "partial_reset")
                self.assertIs(reset["injected"], role == "shared" or arm == "reset_down")
                self.assertLess(reset["at_us"], reset["deadline_us"])
        for arm, expected in (("expiry1", (1, 0)), ("late_open", (1, 1))):
            task = writer(self.fresh(arm))
            self.assertEqual((task["delivery_timeouts"], task["delivery_timeout_resets"]), expected)
        for k in ("delivery_timeouts", "delivery_timeout_resets"):
            writer(self.fresh())[k] = 1
            self.reject("local timeout counters")

    def test_positive_e_one_local_wait_expiry(self):
        task = writer(self.fresh("control_e_local"))
        self.assertEqual((task["delivery_timeouts"], task["delivery_timeout_resets"]), (1, 0))
        self.assertEqual(self.accept()["v0"]["expired"], 1)

    def test_f_header_bytes(self):
        for byte in (True, False, 1.0, "1", -1, 256, None):
            header = tick(self.fresh(), 89, kind="validated")["header"]
            header[0 if byte is not False else 2] = byte
            self.reject("invalid header bytes")
        for length in (31, 33):
            tick(self.fresh(), 89, kind="validated")["header"] = [0] * length
            self.reject("invalid header bytes")

    def test_g_forged_provenance(self):
        folder = RUNS / "on3_fixed"
        read = Path.read_text
        for case in ("combined", "head", "seed", "worktree_changes", "sha256", "binary", "harness",
                     "launcher", "commands", "endpoint", "qlog", "peer", "executable", "role"):
            def changed(path, *args, **kwargs):
                raw = read(path, *args, **kwargs)
                if path.name == "manifest.json":
                    m = json.loads(raw)
                    for k, v in dict(head="different", seed=20, worktree_changes="unreviewed", sha256={}).items():
                        if case in ("combined", k):
                            m[k] = v
                    if case in ("binary", "harness"):
                        suffix = "/a5_client" if case == "binary" else "/check.py"
                        name = next(k for k in m["sha256"] if k.endswith(suffix))
                        m["sha256"][name] = "0" * 64
                    if case == "launcher":
                        m["command"][m["command"].index("prebuilt")] = "bind"
                    return json.dumps(m)
                if path.name == "processes.json":
                    p = json.loads(raw)
                    cmd = p["commands"]
                    if case in ("combined", "commands"):
                        p["commands"] = {}
                    elif case == "endpoint":
                        cmd["relay"].remove("--a5-prebuilt")
                    elif case == "qlog":
                        del cmd["relay"][-2:]
                    elif case == "peer":
                        cmd["relay"][2] = "127.0.0.1:47499"
                    elif case == "executable":
                        cmd["v0"][0] = cmd["relay"][0]
                    elif case == "role":
                        cmd["v0"] = cmd["v1"]
                    return json.dumps(p)
                return raw

            with self.subTest(case=case), patch.object(Path, "read_text", changed), redirect_stdout(io.StringIO()):
                self.assertEqual(check.verdict(folder, write=False), 1)

    def test_positive_a_local_expiry_and_creation_edges(self):
        logs = self.fresh("control_a")
        self.assertEqual(self.accept()["v0"]["expired"], 1)
        miss = one(logs, "relay", "wait_expired")
        miss["entered_us"] = miss["at_us"]
        self.assertEqual(miss["origin_us"], picture(logs, 7, "receipt", "relay", "shared")["origin_us"])
        for r in logs["shared"]:
            if r["kind"] == "generated" and r["track"] == "pc.base":
                r["at_us"] = picture(logs, r["seq"], role="shared", viewer="shared")["origin_us"]
        self.accept()

    def test_positive_b_cut_through_and_equal_stamps(self):
        logs = self.fresh("control_b")
        self.accept()
        f = send_tick(logs, 3)
        ingress = tick(logs, 3, "relay")
        # A common relay publication has to precede *every* viewer's final chunk.
        viewers = [v for v in self.plan["ledger"] if v != "shared"]
        sends = [send_tick(logs, 3, viewer=v) for v in viewers]
        ingress["at_us"] = min(min(s["written_us"] for s in sends),
                               min(tick(logs, 3, v)["receipt_us"] for v in viewers))
        self.assertLessEqual(min(s["write_started_us"] for s in sends), ingress["at_us"])
        f["at_us"] = send_tick(logs, 4)["write_started_us"]
        r = tick(logs, 3)
        r["at_us"] = tick(logs, 4)["origin_us"]
        tick(logs, 3, kind="validated")["at_us"] = r["at_us"]
        self.accept()

    def test_positive_c_post_unlock_log_can_lag(self):
        logs = self.fresh("control_c")
        peak = self.accept()["v0"]["peak_visual"]
        release = picture(logs, 0, "release")
        later = picture(logs, 1)
        self.assertLess(release["released_us"], later["admitted_us"])
        release["at_us"] = later["at_us"] + 1
        self.assertEqual(self.accept()["v0"]["peak_visual"], peak)

    def test_positive_d_equal_task_boundaries(self):
        logs = self.fresh("control_d")
        self.accept()
        close = one(logs, "shared", "producer_close", track="pc.base")
        writer(logs, "shared", "shared")["at_us"] = close["at_us"]
        writer(logs)["at_us"] = close["at_us"]
        one(logs, "v0", "task", work="validate", id="pc.base")["at_us"] = close["at_us"]
        self.accept()

    def test_positive_f_typed_headers(self):
        logs = self.fresh("control_f")
        self.accept()
        headers = [r["header"] for r in logs["v0"] if r["kind"] == "validated"]
        self.assertEqual(len(headers), 150)
        self.assertTrue(all(len(h) == HEADER.size and all(type(b) is int and 0 <= b <= 255 for b in h)
                            for h in headers))

    def test_positive_g_pinned_launch(self):
        folder = RUNS / "control_g"
        self.fresh(folder.name)
        self.accept()
        m, p, v = [json.loads((folder/(name+".json")).read_text())
                   for name in ("manifest", "processes", "verdict")]
        self.assertEqual(m["seed"], SEED)
        self.assertIn("--a5-prebuilt", p["commands"]["relay"])
        self.assertIn("--qlog-dir", p["commands"]["relay"])
        for name in ("manifest", "processes"):
            self.assertEqual(v[name+"_sha256"], digest(folder/(name+".json")))


if __name__ == "__main__":
    RUNS = Path(sys.argv.pop(1))
    unittest.main(verbosity=2)
