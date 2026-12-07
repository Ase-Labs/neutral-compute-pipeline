from __future__ import annotations

import os
from pathlib import Path


def ensure_auth_key(path: Path) -> bytes:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        key = os.urandom(32)
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            pass
        else:
            with os.fdopen(fd, "wb") as handle:
                handle.write(key)
                handle.flush()
                os.fsync(handle.fileno())
    key = path.read_bytes()
    if len(key) < 16:
        raise RuntimeError(f"Authentication key at {path} is too short")
    return key
