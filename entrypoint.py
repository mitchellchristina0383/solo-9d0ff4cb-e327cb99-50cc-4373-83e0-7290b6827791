#!/usr/bin/env python3
"""Container entrypoint: make the data/volume mounts writable, then drop privileges.

The image runs as root only long enough to take ownership of ``$DRILL_DATA_DIR``
and the two dual-mode volume dirs (fresh named volumes are root-owned), then
execs the real command as an unprivileged user.  Running outside Docker as a
non-root user this is a no-op.
"""

from __future__ import annotations

import os
import sys

DRILL_UID = 10001
DRILL_GID = 10001


def managed_dirs() -> list[str]:
    return [
        os.environ.get("DRILL_DATA_DIR", "/data"),
        os.environ.get("DRILL_VOLUME_A", "/vols/a"),
        os.environ.get("DRILL_VOLUME_B", "/vols/b"),
    ]


def take_ownership(path: str) -> None:
    if not os.path.exists(path):
        os.makedirs(path, exist_ok=True)
    for root, dirs, files in os.walk(path):
        os.chown(root, DRILL_UID, DRILL_GID)
        for name in dirs:
            os.chown(os.path.join(root, name), DRILL_UID, DRILL_GID)
        for name in files:
            os.chown(os.path.join(root, name), DRILL_UID, DRILL_GID)


def main() -> None:
    if len(sys.argv) < 2:
        sys.exit("usage: entrypoint.py <command> [args...]")

    if os.geteuid() == 0:
        for path in managed_dirs():
            take_ownership(path)
        os.setgroups([])
        os.setgid(DRILL_GID)
        os.setuid(DRILL_UID)
    else:
        for path in managed_dirs():
            os.makedirs(path, exist_ok=True)

    os.execvp(sys.argv[1], sys.argv[1:])


if __name__ == "__main__":
    main()
