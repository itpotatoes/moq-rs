"""Participant diagnostics inside the launcher's precharged allocation."""
import os
import re

# At most six children and two streams each. Keep the earliest failure.
LIMIT = 16 * 1024
TRUNCATED = b"[truncated]\n"
UNSAFE = re.compile(rb"[^\x20-\x7e\t]|key|secret|token|password|credential|certificate|bearer|"
                    rb"[a-z0-9+/=_-]{32,}|(?:\d+,\s*){12}", re.I)


def sanitized(prefix):
    """Only short printable diagnostic lines. Never persist a PEM block."""
    lines = bytearray()
    pem = False
    for line in prefix.split(b"\n"):
        if b"-----BEGIN" in line:
            pem = True
        if lines:
            lines.extend(b"\n")
        lines.extend(b"[redacted]" if pem or UNSAFE.search(line) else line)
        if b"-----END" in line:
            pem = False
        if len(lines) > LIMIT:
            break
    if len(prefix) > LIMIT or len(lines) > LIMIT:
        return lines[:LIMIT-len(TRUNCATED)] + TRUNCATED
    return lines


def collect(child, directory):
    """One nonblocking drain per stream per poll, including the wait4 poll.
    A descendant holding a duplicate descriptor cannot delay the reap.
    """
    for name in ("stderr", "stdout"):
        pipe = getattr(child.process, name)
        if pipe is None or pipe.closed:
            continue
        if name not in child.output:
            os.set_blocking(pipe.fileno(), False)
            child.output[name] = bytearray()
        prefix = child.output[name]
        try:
            block = os.read(pipe.fileno(), 65536)
        except BlockingIOError:
            block = b""
        prefix.extend(block[:LIMIT+1-len(prefix)])
        if child.status is not None:
            pipe.close()
            if prefix:
                path = directory/"launcher"/(child.role+"."+name)
                fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                with os.fdopen(fd, "wb") as stream:
                    stream.write(sanitized(prefix))
                    stream.flush()
                    os.fsync(fd)
