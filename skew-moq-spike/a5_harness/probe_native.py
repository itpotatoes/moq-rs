"""Run the ignored native FIN/STOP and priority test on assigned IPv4 loopback ports."""
import argparse
import os
import subprocess
import tempfile

from fixture import DEFAULT_RANGE, OUT, WORK, require
from launch import ephemeral_tls


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ports", type=int, nargs=2, default=range(DEFAULT_RANGE[0], DEFAULT_RANGE[0]+2))
    ports = parser.parse_args().ports
    require(len(set(ports)) == 2 and all(1 <= p <= 65535 for p in ports), "invalid probe ports")
    with tempfile.TemporaryDirectory(dir=OUT) as directory:
        cert = os.path.join(directory, "loopback.pem")
        fd = os.memfd_create("probe-tls")
        try:
            ephemeral_tls(cert, fd, 5)
            env = dict(os.environ, A5_LISTENER=str(ports[0]), A5_CLIENT=str(ports[1]),
                       A5_CERT=cert, A5_DISPOSABLE_FD=f"/proc/{os.getpid()}/fd/{fd}")
            subprocess.run(["cargo", "test", "--offline", "--locked", "-p", "moq-transport",
                            "--lib", "--", "--ignored", "--nocapture",
                            "diagnostic_native_terminal_and_first_enqueue"],
                           cwd=WORK, env=env, check=True, timeout=45)
        finally:
            os.close(fd)


if __name__ == "__main__":
    main()
