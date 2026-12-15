"""Inert test participant. Follows the I2 release protocol and generates nothing.

Spawned by the production launcher with the production descriptor. It opens
no socket and carries no media. Behaviour comes from its own synthetic
projection, which tests write; the launcher passes only the sealed fd.
"""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from i1.common import decode, digest, encode, now  # noqa: E402
from i2 import plan, schema as c  # noqa: E402
from i2.entry.release import GRANT, Interlock, keys, qualified, sessions  # noqa: E402
from i2.entry.timeline import LEAD_US, deadlines  # noqa: E402


def main(argv):
    flag, role, run, fixture, t0, fd, sha, manifest, tls, watchdog, slot_id, *tail = argv
    assert bool(tail) == (fixture == "lifecycle-B.v1" and role in ("shared", "relay"))
    if tail:
        os.close(int(tail[0]))
    if role == "proxy":
        assert len(os.environ["I2_PROXY_PROCESS"]) == 16
        assert not os.get_blocking(int(os.environ["I2_LOSS_FD"]))
    assert flag == "--i2"
    # Absolute watchdog first, before reading the descriptor.
    remaining = int(watchdog)-now()
    assert remaining > 0
    signal.signal(signal.SIGALRM, signal.SIG_DFL)
    signal.setitimer(signal.ITIMER_REAL, remaining/1e6)
    # Session material exactly as the Rust descriptor check: the relay alone
    # receives the A6 disposable key, with loopback.pem in the attempt directory.
    assert (role == "relay") == (int(tls) >= 3)
    if role == "relay":
        with os.fdopen(int(tls), "rb") as f:
            assert b"PRIVATE KEY" in f.read(65536)
        assert b"BEGIN CERTIFICATE" in (Path.cwd()/"loopback.pem").read_bytes()
    with os.fdopen(int(fd), "rb") as f:
        raw = f.read(65537)
    assert digest(raw) == sha
    doc = decode(raw)
    b = doc["behavior"]
    slot = c.Slot.loads(doc["slot"].encode())
    assert str(slot.fixture) == fixture and doc["role"] == role and slot.stable_id == slot_id
    ctx = plan.Context(slot, run, int(t0)-LEAD_US, Path.cwd())
    d = deadlines(slot, ctx.launch_us)
    here = Path.cwd()
    handoff = (here/"handoff.json").read_bytes() if "proxy" in plan.topology(slot) else None
    lock = Interlock(ctx, manifest, d, Path(doc["series_root"]), handoff=handoff)

    native = reserved(here, role, run)
    if b.get("setup_bytes"):
        # Sparse synthetic journal, removed at extension so final usage is zero.
        (here/role).mkdir()
        with (here/role/"setup").open("xb") as f:
            f.truncate(b["setup_bytes"])

    def extension():
        """W8-BUDGET-RS interface §3, lock-free on every poll before the release."""
        if native is None or native["media"] == native["budget"] or native["applied"]:
            return
        path = here/(role+".extend")
        if not path.exists() or (here/"release.staged").exists() or (here/"release.json").exists():
            return
        raw = path.read_bytes()
        doc = decode(raw)
        if not (encode(doc) == raw and sorted(doc) == ["from_B", "ledger", "role", "run", "to_B"]
                and doc["role"] == role and doc["run"] == run and doc["from_B"] == native["budget"]
                and doc["to_B"] == native["media"] and type(doc["ledger"]) is str and len(doc["ledger"]) == 64):
            os._exit(6)               # a defect: no acknowledgement, no seal
        mode = b.get("extension")
        if mode == "none":
            return                    # never applies, never acknowledges
        native["applied"] = True
        if b.get("setup_bytes"):
            (here/role/"setup").unlink()
        if mode == "late":
            time.sleep(b.get("ack_delay_us", 0)/1e6)
        ledger = "0"*64 if mode == "mismatch" else doc["ledger"]
        tmp = here/f".{role}.extended.tmp"
        with tmp.open("xb") as f:
            f.write(encode(dict(at=now(), ledger=ledger, role=role, run=run, to_B=doc["to_B"])))
            os.fchmod(f.fileno(), 0o400)
            os.fsync(f.fileno())
        os.link(tmp, here/(role+".extended"))
        tmp.unlink()
        native["acknowledged"] = mode != "mismatch"

    def finish():
        if native:
            from i2.tests.entry.support import empty_journal
            empty_journal(here, role, run, native["media"] if native["applied"] else native["budget"], now())

    def withheld():
        extension()
        if (here/"withheld").exists():
            if b.get("no_seal"):
                os._exit(0)
            # W8-FIXRS item 5: the Rust role seals only after its teardown.
            time.sleep(b.get("teardown_us", 0)/1e6)
            finish()
            lock.close_generator(role, b.get("cause", "withheld"), 0)
            os._exit(0)

    def wait(name):
        while not (here/name).exists():
            withheld()
            time.sleep(.002)

    if b.get("ignore_term"):
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    if b.get("no_watchdog"):
        signal.setitimer(signal.ITIMER_REAL, 0)     # a wedged child watchdog
    if b.get("orphan"):
        subprocess.Popen(["/bin/sleep", "300"], start_new_session=True,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if b.get("setup_exit") is not None:
        if b.get("setup_cause"):
            finish()
            lock.close_generator(role, b["setup_cause"], 0)
        os._exit(b["setup_exit"])
    roles = plan.topology(slot)
    if role == "relay":
        (here/"listen.ready").touch(exist_ok=False)
        if "shared" in roles:
            wait("shared.connected")
            (here/"upload.ready").touch(exist_ok=False)
    elif role == "proxy":
        wait("listen.ready")
        (here/"link.ready").touch(exist_ok=False)
    elif role == "shared":
        wait("listen.ready")
        (here/"shared.connected").touch(exist_ok=False)
    delay = b.get("ready_at_us")
    if delay is not None:
        while now() < ctx.launch_us+delay:
            withheld()
            time.sleep(.002)
    generations = dict.fromkeys(keys(slot, role), 1)
    if role == "proxy":
        generations["qualified"] = qualified(handoff)
    if role != "proxy" and not b.get("no_gauge"):
        # The Rust role's file channel: `<role>.gauge` rewritten while it lives.
        gauge(here, role, b.get("gauge") or dict(peak_B=0, high=0, lost=False))
    if b.get("loss"):
        (here/(role+".loss")).touch()
    try:
        lock.ready(role, generations, [GRANT]*sessions(slot, role))
    except ValueError:
        pass                      # late: wait for the launcher's withholding
    if b.get("crash_after_ready"):
        os._exit(3)
    if b.get("kill_launcher"):
        os.kill(os.getppid(), signal.SIGKILL)        # the launcher dies after spawning everyone
    if b.get("revoke"):
        lock.revoke(role, b["revoke"], generations[b["revoke"]])
    while not (here/"release.json").exists():
        withheld()
        time.sleep(.002)
    lock.observe(role)
    while not lock.due(role, d.t0):
        time.sleep(.001)
    if native is not None and native["media"] > native["budget"] and not native.get("acknowledged"):
        # Interface §4: no production without an applied, acknowledged extension.
        end(here, lock, role, run, 0, None)
        os._exit(7)
    if b.get("terminal"):
        lock.revoke(role, b["terminal"], generations[b["terminal"]])
        end(here, lock, role, run, 0, None)
        return settle(here, role, run, d, b, finish)
    if b.get("stall"):
        while True:
            time.sleep(1)
    if role == "proxy":
        # W8-FIXRS item 6: the proxy forwards until both senders are done
        # (a complete released `.end` and the W2 `.quiet` marker).
        while not all((here/(r+".end")).exists() and (here/(r+".quiet")).exists() for r in ("relay", "v0")):
            time.sleep(.002)
        end(here, lock, role, run, b.get("generated", 1), None)
        return 0
    while now() < d.t0+d.duration:
        time.sleep(.002)
    from i2.tests.entry.support import generated
    actual = generated(role, d.duration*30//1_000_000, d.t0)
    count = b.get("generated", actual["generated"])
    end(here, lock, role, run, count, actual.get("through_us", now()) if count else None)
    return settle(here, role, run, d, b, finish)


def reserved(here, role, run):
    """`<role>.reserved` as `Wired::bind` reads it (interface §1); None for the proxy."""
    path = here/(role+".reserved")
    if role == "proxy" or not path.exists():
        return None
    doc = decode(path.read_bytes())
    assert doc["role"] == role and doc["run"] == run and type(doc["budget_B"]) is int
    media = doc.get("media_B", doc["budget_B"])
    assert type(media) is int and media >= doc["budget_B"]
    return dict(budget=doc["budget_B"], media=media, applied=False)


def settle(here, role, run, d, b, finish):
    """W2 `network::settle` as the released Rust role runs it (i1_role/main.rs
    `finish`, network.rs `settle`): keep the sessions until D, write `.quiet`
    after the endpoint drop and runtime join, then wait for the supervisor's
    `drain` with deadline D+4 s, failing once now+1 s reaches it (D+3 s)."""
    if role == "proxy":
        return 0
    while now() <= d.D:
        time.sleep(.002)
    (here/(role+".quiet")).touch(exist_ok=False)
    deadline = d.D+4_000_000
    while not (here/"drain").exists():
        if now()+1_000_000 >= deadline:
            print(f"{role}: drain fence", file=sys.stderr)
            return 4
        time.sleep(.002)
    finish()
    return 0


def gauge(here, role, fields):
    def write():
        tmp = here/f".{role}.gauge"
        tmp.write_text(json.dumps(dict(role=role, **fields, at=now())))
        tmp.rename(here/f"{role}.gauge")
    write()

    def loop():
        while True:
            time.sleep(.05)
            write()
    threading.Thread(target=loop, daemon=True).start()


def end(here, lock, role, run, generated, through):
    from i1.launch import immutable
    doc = dict(run=run, role=role, at=now(), released=True, generated=generated)
    if through is not None:
        doc["through_us"] = through
    immutable(here/(role+".end"), doc)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
