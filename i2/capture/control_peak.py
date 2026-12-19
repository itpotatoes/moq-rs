"""Offline S3 engineering readback of one 14-second role journal.

Use independently retained master and seal hashes. The schedule cuts are
nominal. A complete table alone cannot certify the transport or a rehearsal.
"""
import argparse
from collections import Counter
from pathlib import Path
import sys

from i1.common import RUN, decode, digest, encode, integer, require
from i2 import pins, schema as c
from . import storage

THRESHOLDS = (256, 512, 768)
LIMIT = c.Definitions().tasks_per_session
CLIENTS = ("shared", "v0", "v1", "v2")
IO = {"control_in", "control_out", "meter", "uni", "datagrams", "timeouts"}
OWNERS = {"upload", "serve", "reports", "pump", "PUBLISH", "attest"}
TERMINALS = {"connection", "i2_monitor_start", "i2_monitor_end", "io_stopped",
             "receiver_inventory", "connection_end"}


class Pool:
    def __init__(self, role, connection, time):
        self.role, self.n = role, connection
        self.session = self.peer = None
        self.serial = self.writers = self.controls = self.visual_headers = 0
        self.tasks, self.markers = {}, {}
        self.monitor = None
        self.work, self.births = Counter(), Counter()
        self.io = {name: Counter() for name in ("io_start", "io_end", "io_join")}
        self.observers = 0
        self.last = time.launch_us
        self.t0, self.d = time.t0_us, time.drain_us
        self.peak = None
        self.windows = []
        for label, end in zip(("setup", "0-3", "3-9", "9-14", "14-O", "O-D", "post-D"),
                              (self.t0, self.t0+3000000, self.t0+9000000, self.t0+14000000,
                               time.observation_us, self.d, None)):
            self.windows.append(dict(window=label, through_us=end, peak=0, carry=0,
                                     dwell_us={str(k): 0 for k in THRESHOLDS}))
        self.index = 0

    def advance(self, at):
        require(at >= self.last, "permit time regression")
        while True:
            w = self.windows[self.index]
            cut = w["through_us"]
            # D itself belongs to the preceding interval. Dwell uses elapsed
            # time, so a birth and free at the same stamp have zero duration.
            cross = cut is not None and (at > cut or at == cut != self.d)
            stop = cut if cross else at
            for k in THRESHOLDS:
                if self.controls > k:
                    w["dwell_us"][str(k)] += stop-self.last
            self.last = stop
            if not cross:
                return w
            self.index += 1
            self.windows[self.index].update(carry=self.controls, peak=self.controls)

    def permit(self, seq, at, x):
        category = x["uni"]
        ident = integer(x["id"], 1)
        require(type(category) is bool, "permit category")
        window = self.advance(at)
        if x["action"] == "birth":
            require(ident == self.serial+1, "shared permit serial")
            self.serial = ident
            name = x["work"]
            require(name in IO | OWNERS | {"writer", "session", "anchor", "monitor", "generator",
                                          "relay_clock", "visual", "sub_output"}
                    and category == (name == "writer"), "work category")
            if name == "monitor":
                self.monitor = seq
            self.tasks[ident] = category, name
            self.births[name] += 1
            delta = 1
        else:
            require(x["action"] == "free" and ident in self.tasks, "unowned free")
            original, name = self.tasks.pop(ident)
            require(category == original and "work" not in x, "free category")
            if name in {"session", "monitor", "anchor", "generator", "relay_clock"}:
                require("i2_monitor_end" in self.markers, "early owner release")
            delta = -1
        if category:
            self.writers += delta
            require(integer(x["count"]) == self.writers <= 16384, "writer count")
            return
        self.controls += delta
        require(integer(x["count"]) == self.controls <= LIMIT, "control count")
        self.work[name] += delta
        window["peak"] = max(window["peak"], self.controls)
        if self.peak is None or self.controls > self.peak["count"]:
            self.peak = dict(count=self.controls, seq=seq, at_us=at, offset_us=at-self.t0,
                             work=dict(+self.work))

    def observe(self, seq, at, kind, x):
        session, peer = integer(x["session"], 1), integer(x["peer"], 1, 65535)
        if self.session is None:
            self.session, self.peer = session, peer
        require((session, peer) == (self.session, self.peer), "local session scope")
        if kind == "sub_task":
            require("connection" in self.markers, "permit before connection")
            self.permit(seq, at, x)
        elif kind in TERMINALS:
            require(kind not in self.markers, "duplicate marker")
            self.markers[kind] = seq, at, x
        elif kind in self.io:
            self.io[kind][x["work"]] += 1
        elif kind == "observer_join":
            require(not x["active"] and not x["failed"], "observer settlement")
            self.observers += 1
        elif kind == "header" and self.role == "relay" and not self.n:
            self.visual_headers += int(x["alias"] != 1)

    def finish(self, through, dynamic):
        self.advance(through)
        self.windows[-1]["through_us"] = through
        require(self.markers.keys() == TERMINALS and self.observers, "missing endpoint interval")
        start, end = self.markers["i2_monitor_start"], self.markers["i2_monitor_end"]
        close = self.markers["connection_end"]
        inv = self.markers["receiver_inventory"][2]
        require(self.monitor and self.monitor < start[0] and start[1] < self.t0 and start[0] < close[0] < end[0] and close[1] > self.d
                and close[2]["closed"] is True and close[2]["close"]["accepted"] is True
                and close[2]["terminal"] == end[2]["terminal"], "terminal interval")
        require(inv["through"] > self.d and inv["clock"] == "CLOCK_MONOTONIC"
                and inv["reads"] == inv["attested"] and not any(inv[k] for k in ("aliases","readers","validations"))
                and not self.markers["io_stopped"][2]["active"], "receiver settlement")
        io = IO | ({"sub_output"} if dynamic and self.role == "relay" and self.n == 1 else set())
        # IoSet reserves meter in both modes. I2 runs the independent
        # monitor, so there is no inline meter future to join.
        require(all(counts == Counter(io-{"meter"}) for counts in self.io.values()), "IO settlement")
        upload = self.role == "relay" and self.n == 0
        sub = dynamic and self.n == 1
        expected = Counter(io)
        expected.update(session=1, monitor=1)
        if upload:
            expected.update(anchor=3, upload=33, visual=self.visual_headers)
        elif self.role == "relay":
            expected.update(serve=1 if sub else 33, reports=1, pump=int(not sub), relay_clock=1)
        elif self.role == "shared":
            expected.update(serve=33, generator=1)
        else:
            expected.update(attest=1 if sub else 33, PUBLISH=1, generator=1)
        require(self.births == expected + Counter(writer=self.births["writer"]), "control roster")
        require(self.peak and not self.tasks and self.controls == self.writers == 0, "unsettled permits")
        return dict(role=self.role, connection=self.n, session=self.session, upload=upload,
                    peak=self.peak, final=self.controls, writer_final=self.writers, serial=self.serial,
                    above_768=self.peak["count"] > 768, windows=self.windows,
                    dwell_us={str(k): sum(w["dwell_us"][str(k)] for w in self.windows) for k in THRESHOLDS})


def replay(directory, role, seal_sha256, master, manifest_sha256):
    """No credit for partial tables. Invalid or absent evidence returns unknown."""
    try:
        raw = master.read_bytes()
        require(digest(raw) == manifest_sha256, "master digest")
        doc = decode(raw)
        require(doc["inputs"] == pins.inputs() and integer(doc["limits"]["control_tasks"]) == LIMIT,
                "S3 design")
        run = doc["run"]
        require(RUN.fullmatch(run) and role in doc["ports"], "run or role")
        time = c.Timeline.loads(encode(doc["timeline"]))
        require(time.fixture in (c.Fixture.COMPARISON, c.Fixture.CONCURRENT), "14 s fixture")
        connections = range(4) if role == "relay" else (CLIENTS.index(role),)
        pools = {n: Pool(role, n, time) for n in connections}
        active, expected = set(), Counter()
        started = set()
        joined = False

        def observe(seq, at, kind, x):
            nonlocal joined
            if kind == "task_start":
                require(not joined and integer(x["id"], 1) not in started, "duplicate owner")
                started.add(x["id"])
                require(len(active) < 256, "role owner bound")
                active.add(x["id"])
                expected[x["work"]] += 1
            elif kind == "task_end":
                require(x["result"] == "completed", "aborted or failed owner")
                active.remove(x["id"])
            elif kind == "owner_join":
                require(not joined and not active and not any(x[k] for k in
                        ("cancelled", "timeout", "failed", "panic", "active", "leases")), "owner settlement")
                joined = True
            if kind in TERMINALS | {"sub_task", "io_start", "io_end", "io_join", "observer_join", "header"}:
                pools[integer(x["connection"], 0, 3)].observe(seq, at, kind, x)

        seal = storage.native(directory, run, role, seal_sha256, observe)
        require(seal["status"] == "closed" and joined and not active, "incomplete journal")
        require(len({p.session for p in pools.values()}) == len(pools), "reused local session")
        require(expected == Counter({k: sum(p.births[k] for p in pools.values()) for k in OWNERS}),
                "owner permits")
        results = [p.finish(seal["through"], doc["slot"]["arm"] == c.Arm.SUB) for p in pools.values()]
        return dict(status="complete", run=run, role=role, seal_sha256=seal_sha256,
                    manifest_sha256=manifest_sha256, through_us=seal["through"], pools=results)
    except (OSError, ValueError, KeyError, TypeError, IndexError, EOFError, OverflowError, UnboundLocalError) as exc:
        return dict(status="unknown", role=role, reason=str(exc)[:160], pools=[])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--role", choices=("relay", *CLIENTS), default="relay")
    parser.add_argument("--master", type=Path, required=True)
    parser.add_argument("--manifest-sha256", required=True)
    parser.add_argument("--seal-sha256", required=True)
    result = replay(**vars(parser.parse_args()))
    sys.stdout.buffer.write(encode(result))
    return 0 if result["status"] == "complete" else 2


if __name__ == "__main__":
    raise SystemExit(main())
