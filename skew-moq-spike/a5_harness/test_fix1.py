"""FIX1 regressions against fresh recordings. All mutations stay in memory."""
from copy import deepcopy
import json
from pathlib import Path
import sys
import unittest

from check import audit, key, load
from fixture import EXPIRE, FRAMES, HEADER, port_map


def one(logs, role, kind, **fields):
    row, = (r for r in logs[role] if r["kind"] == kind and
            all(r.get(k) == v for k, v in fields.items()))
    return row


def tick(logs, seq, role="v0", kind="receipt"):
    return one(logs, role, kind, track="tick", object=seq)


class Replay(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixed = load(RUNS / "on3_fixed")[:2]
        cls.expiry = load(RUNS / "expiry1")[:2]
        for plan, logs in (cls.fixed, cls.expiry):
            audit(plan, logs, True)

    def test_late_open_and_final_write(self):
        for stage in ("open", "write"):
            for extra in (0, 1):
                plan, logs = deepcopy(self.fixed)
                fields = dict(viewer="v0", track="pc.base", group=29)
                f = one(logs, "relay", "forward", **fields)
                release = one(logs, "relay", "release", **fields)
                delay = f["deadline_us"] + extra - f["opened_us" if stage == "open" else "written_us"]
                # Keep the rest of the timeline internally ordered.
                for row in (f, release):
                    if stage == "open":
                        row["opened_us"] += delay
                        row["priority_us"] += delay
                    row["at_us"] += delay
                if stage == "open":
                    f["prefix_us"] += delay
                    f["write_started_us"] += delay
                f["written_us"] += delay
                r = one(logs, "v0", "receipt", **fields)
                for k in ("origin_us", "receipt_us", "at_us"):
                    r[k] += delay
                one(logs, "v0", "validated", **fields)["at_us"] += delay
                one(logs, "v0", "task", work="receive", id=r["stream"])["at_us"] += delay
                with self.assertRaisesRegex(ValueError, "late " + stage):
                    audit(plan, logs, True)

    def test_ack_and_receipt_are_outside_handoff_deadline(self):
        plan, logs = deepcopy(self.fixed)
        fields = dict(viewer="v0", track="pc.base", group=29)
        f = one(logs, "relay", "forward", **fields)
        one(logs, "relay", "release", **fields)["at_us"] = f["deadline_us"] + 10
        r = one(logs, "v0", "receipt", **fields)
        r["receipt_us"] = r["at_us"] = f["deadline_us"] + 20
        one(logs, "v0", "validated", **fields)["at_us"] = r["at_us"] + 1
        one(logs, "v0", "task", work="receive", id=r["stream"])["at_us"] = r["at_us"] + 1
        audit(plan, logs, True)

    def test_expiry_origin_and_pre_admission(self):
        for change in ("early", "shift", "charge", "gate", "admission", "open", "stream"):
            plan, logs = deepcopy(self.expiry)
            r = one(logs, "relay", "wait_expired")
            if change == "early":
                r["at_us"] = r["deadline_us"] - 1
            elif change == "shift":
                r["origin_us"] -= 10
                r["deadline_us"] -= 10
            else:
                r.update({"charge":dict(visual_charge=1), "gate":dict(gate={"charged":1}),
                          "admission":dict(admitted_us=r["entered_us"]),
                          "open":dict(opening_us=r["entered_us"]), "stream":dict(stream=11)}[change])
            with self.assertRaises(ValueError):
                audit(plan, logs, True)

    def test_receipts_and_validation(self):
        for case, message in (("ingress", "before ingress"), ("validation", "validation before"),
                              ("order", "persistent tick order"), ("write", "object write time")):
            plan, logs = deepcopy(self.fixed)
            r = tick(logs, 3)
            if case == "ingress":
                r["receipt_us"] = tick(logs, 3, "relay")["receipt_us"] - 1
            if case == "validation":
                r["receipt_us"] = r["at_us"] = tick(logs, 3, kind="validated")["at_us"] + 1
            if case == "order":
                r["receipt_us"] = r["at_us"] = tick(logs, 4)["receipt_us"] + 1
                for i in (3, 4):
                    tick(logs, i, kind="validated")["at_us"] = r["at_us"] + 1
            if case == "write":
                f = one(logs, "relay", "forward", viewer="v0", track="tick", object=3)
                f["write_started_us"] = f["origin_us"] - 1
            with self.assertRaisesRegex(ValueError, message):
                audit(plan, logs, True)

    def test_stop_raw_zero_and_mapped(self):
        for code in (0, 0x52e4a40fa8db + 2):
            for outcome in ("stopped", "acked"):
                plan, logs = deepcopy(self.fixed)
                one(logs, "relay", "release", viewer="v0", track="pc.base", group=0).update(
                    outcome=outcome, stop_code=code)
                with self.assertRaisesRegex(ValueError, "wrong visual release"):
                    audit(plan, logs, True)

    def test_task_outcomes_and_drain(self):
        for role, work in (("shared", "forward"), ("relay", "forward"), ("relay", "receive"),
                           ("v0", "validate"), ("v0", "receive")):
            for status in ("failed", "aborted", "missing"):
                plan, logs = deepcopy(self.fixed)
                task = next(r for r in logs[role] if r.get("work") == work)
                if status == "missing":
                    logs[role].remove(task)
                else:
                    task["outcome"] = status
                with self.assertRaisesRegex(ValueError, "task"):
                    audit(plan, logs, True)
        for role, kind in (("shared", "drained"), ("relay", "terminal")):
            plan, logs = deepcopy(self.fixed)
            one(logs, role, kind, viewer="shared")["at_us"] = plan["t0_us"] + 1_700_000
            with self.assertRaisesRegex(ValueError, "premature drain"):
                audit(plan, logs, True)

    def test_first_enqueue(self):
        for role, viewer in (("shared", "shared"), ("relay", "v0")):
            for change in ("rank", "time"):
                plan, logs = deepcopy(self.fixed)
                r = one(logs, role, "forward", viewer=viewer, track="pc.base", group=1)
                if change == "rank":
                    r["first_priority"] = 2**31-1
                else:
                    r["prefix_us"] = r["priority_us"] - 1
                with self.assertRaisesRegex(ValueError, "priority"):
                    audit(plan, logs, True)

    def test_wire_id_and_filler_type(self):
        for role in ("relay", "v0"):
            for change in ({"decoded_object":6}, {"decoded_object":True}, {"stream":400003}):
                plan, logs = deepcopy(self.fixed)
                tick(logs, 1, role).update(change)
                with self.assertRaises(ValueError):
                    audit(plan, logs, True)
        for invalid in ("false", 1, None, False, [True]):
            plan, logs = deepcopy(self.fixed)
            tick(logs, 1, kind="validated")["valid"] = invalid
            with self.assertRaisesRegex(ValueError, "filler"):
                audit(plan, logs, True)

    def test_explicit_and_range_ports(self):
        self.assertEqual(port_map(3, (47530, 47540))["v2"], 47534)
        self.assertEqual(port_map(1, explicit=[47505, 47501, 47504])["shared"], 47501)
        for ports in ([1, 2], [0, 2, 3], [1, 2, 2], [1, 2, 65536]):
            with self.assertRaises(ValueError):
                port_map(1, explicit=ports)

    def test_live_negative_evidence_and_next_groups(self):
        for run in ("late_open", "reset_up", "reset_down"):
            folder = RUNS / run
            plan, logs, _ = load(folder)
            self.assertEqual(plan["fault"], run)
            late = run == "late_open"
            message = "late open" if late else "partial visual reset"
            with self.assertRaisesRegex(ValueError, message):
                audit(plan, logs, True)
            self.assertIn(message, json.loads((folder/"verdict.json").read_text())["rejection"])
            failed = [json.loads(line) for line in (folder/"failed_ledger.jsonl").read_text().splitlines()]
            self.assertEqual(len(failed), sum(map(len, plan["ledger"].values())))
            self.assertTrue(all(row["verified"] is False for row in failed))
            fault = dict(track="pc.base", group=EXPIRE)
            item, = (i for i in plan["objects"] if i["track"] == "pc.base" and i["group"] == EXPIRE)
            relay = one(logs, "relay", "receipt", **fault)
            if late:
                event = one(logs, "relay", "late_open", **fault)
                self.assertEqual(event["origin_us"], relay["origin_us"])
                self.assertEqual(event["deadline_us"], event["origin_us"] + 180000)
                self.assertLessEqual(event["deadline_us"], event["opened_us"])
                self.assertLessEqual(event["admitted_us"], event["opening_us"])
                self.assertTrue(event["reset"])
                self.assertEqual(event["visual_charge"], item["size"]+HEADER.size)
            else:
                one(logs, "v0", "discarded", **fault)
                for src, dst in (("shared", "relay"), ("relay", "v0")):
                    r = one(logs, dst, "receipt", **fault)
                    if run == "reset_down" and dst == "relay":
                        self.assertEqual(r["boundary"], "receive_complete")
                        continue
                    event = one(logs, src, "partial_reset", **fault)
                    self.assertTrue(event["reset"])
                    self.assertEqual(event["stream"], r["stream"])
                    self.assertEqual(r["boundary"], "receive_timeout")
                    self.assertTrue(0 < r["received"] < item["size"]+HEADER.size)
            valid = [r for r in logs["v0"] if r["kind"] == "validated" and r["valid"] is True]
            expected = {key(plan["objects"][i]) for i in plan["ledger"]["v0"]} - {("pc.base", EXPIRE, 0, 0)}
            self.assertEqual({key(r) for r in valid}, expected)
            self.assertEqual(len(valid), len(expected))
            rows = {key(i):i for i in plan["objects"]}
            for result in valid:
                row = rows[key(result)]
                generated = one(logs, "shared", "generated", track=row["track"], seq=row["seq"])
                self.assertEqual(HEADER.unpack(bytes(result["header"])),
                                 (1, int(row["track"] == "tick"), row["tier"], row["seq"],
                                  row["pts_us"], row["event"], generated["gen_us"], row["size"]))
            self.assertEqual(sum(r["track"] == "pc.base" and r["group"] > EXPIRE for r in valid),
                             FRAMES - EXPIRE - 1)


if __name__ == "__main__":
    RUNS = Path(sys.argv.pop(1))
    unittest.main(verbosity=2)
