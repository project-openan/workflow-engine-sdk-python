# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# SPDX-License-Identifier: Apache-2.0

"""Cross-process ownership and atomic writes for the execution spool."""

import errno
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from ._events import LIFECYCLE_EVENTS

LIFECYCLE_HEADROOM_PERCENT = 10


class SpoolInUseError(OSError):
    """Another reporter already owns the spool namespace."""


class SpoolLease:
    def __init__(self, namespace: Path):
        # Keep the lock file in place: unlinking it would allow a second process to lock
        # a different file while the first owner still has its descriptor open.
        lock_file = (namespace / "owner.lock").open("a+b")
        try:
            lock_file.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            lock_file.close()
            if error.errno in {errno.EACCES, errno.EAGAIN, errno.EDEADLK}:
                raise SpoolInUseError("Execution spool namespace is already owned") from error
            raise
        self._file = lock_file

    def close(self) -> None:
        self._file.close()


def persist_event(path, event, content, quarantined, used_bytes, quota, *, replace):
    """Atomically store an encoded event and update quota usage."""
    if (quarantined / event["subject"]).exists() or (not replace and path.exists()):
        return used_bytes, False
    previous = path.stat().st_size if path.exists() else 0
    ceiling = quota if event["type"] in LIFECYCLE_EVENTS else (
        quota * (100 - LIFECYCLE_HEADROOM_PERCENT) // 100
    )
    used_after_write = used_bytes + len(content) - previous
    if used_after_write > ceiling:
        raise OSError("Execution observation spool quota exceeded")
    path.parent.mkdir(exist_ok=True)
    temporary = None
    try:
        with NamedTemporaryFile(dir=path.parent, suffix=".tmp", delete=False, mode="wb") as handle:
            temporary = Path(handle.name)
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return used_after_write, True
