"""Attempt-local descriptors specified by mv.i2.w8fix.wire.1."""
from contextlib import contextmanager
import os
import socket

from i1.common import decode, encode, integer, require
from i1.launch import immutable, sync
from i2 import schema as c
from . import decision


@contextmanager
def barrier(ctx):
    ends = {}
    try:
        if ctx.slot.fixture == c.Fixture.LIFE_B:
            shared, relay = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
            ends.update(shared=shared, relay=relay)
            for sock in ends.values():
                sock.getpeername()
                require(sock.fileno() >= 3 and sock.type == socket.SOCK_DGRAM, "barrier socket")
            immutable(ctx.directory/"barrier.json", dict(version="mv.i2.barrier.1", run=ctx.run,
                      slot=ctx.slot.stable_id, owners={r: os.fstat(s.fileno()).st_ino for r, s in ends.items()}))
        yield ends
    finally:
        for sock in ends.values():
            sock.close()


def loss_payload(raw, run):
    x = decode(raw)
    require(len(raw) <= 512 and raw == encode(x) and len(x) == 8
            and x[:3] == ["mv.i2.loss.1", run, "proxy"], "proxy loss record")
    _, _, _, through, attempts, persisted, first, lost = x
    integer(through)
    require(len(attempts) == len(persisted) == 2
            and all(integer(a) >= integer(b) for a, b in zip(attempts, persisted))
            and sum(attempts)-sum(persisted) == integer(lost, 1)
            and integer(first, 1) == sum(persisted)+1, "proxy loss counters")
    return x


class FailurePipe:
    """Only the proxy inherits the nonblocking write end. The independent guard reads."""
    def __init__(self, directory):
        self.directory = directory
        self.r, self.w = os.pipe2(os.O_NONBLOCK | os.O_CLOEXEC)
        self.process = os.urandom(8).hex()
        self.seen = False
        try:
            with (directory/"guard.failure").open("xb") as f:
                os.posix_fallocate(f.fileno(), 0, 512)
                os.fsync(f.fileno())
            sync(directory)
        except BaseException:
            self.close()
            raise

    def close(self):
        for name in ("r", "w"):
            fd = getattr(self, name)
            if fd >= 0:
                os.close(fd)
                setattr(self, name, -1)

    def read(self, stop, clock):
        try:
            raw = os.read(self.r, 513)
        except BlockingIOError:
            return
        if raw:
            stop(clock(), "proxy loss")
            require(not self.seen, "duplicate proxy loss")
            self.seen = True
            with (self.directory/"guard.failure").open("r+b") as f:
                f.write(raw)
                f.truncate()
                f.flush()
                os.fsync(f.fileno())
            loss_payload(raw, self.directory.name)
