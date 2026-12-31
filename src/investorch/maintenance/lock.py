"""OS ownership is independent of discovery metadata, process IDs and pathname spelling."""

import os
import time
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from pathlib import Path

from investorch.config import InstanceError

_fds: ContextVar[tuple[int, ...]] = ContextVar("service_descriptors", default=())


class InstanceBusy(InstanceError):
    """A service, a retiring Worker or another maintenance operation owns the instance."""


def inherited_descriptors() -> tuple[int, ...]:
    """Pin service ownership until any orphaned Unix Worker has also exited."""
    return _fds.get()


@contextmanager
def _windows_lock(path: Path):
    import ctypes
    from ctypes import wintypes

    # An exclusive named object disappears with its last handle, even on a crash.
    identity = path.stat()
    name = rf"Global\InvestOrch-{identity.st_dev:x}-{identity.st_ino:x}"
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    create = kernel.CreateMutexW
    create.restype = wintypes.HANDLE
    create.argtypes = (wintypes.LPVOID, wintypes.BOOL, wintypes.LPCWSTR)
    kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
    handle = create(None, False, name)
    if not handle:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        if ctypes.get_last_error() == 183:  # ERROR_ALREADY_EXISTS
            raise InstanceBusy("The instance is in use. Check service status and stop writers before maintenance.")
        yield
    finally:
        kernel.CloseHandle(handle)


@contextmanager
def maintenance_lock(path: Path, *, wait: float = 0):
    """Lock an existing root or ledger by filesystem identity without editing it."""
    if os.name == "nt":
        with _windows_lock(path):
            yield
        return
    import fcntl

    descriptor = os.open(path, os.O_RDONLY)
    try:
        deadline = time.monotonic() + wait
        while True:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError as exc:
                if time.monotonic() >= deadline:
                    raise InstanceBusy(
                        "Instance in use. Check service status and stop the service before offline maintenance."
                    ) from exc
                time.sleep(0.025)
        token = _fds.set((*_fds.get(), descriptor))
        try:
            yield
        finally:
            _fds.reset(token)
    finally:
        os.close(descriptor)


def occupied(path: Path) -> bool:
    try:
        with maintenance_lock(path):
            return False
    except InstanceBusy:
        return True


def ledger_lock(database: Path, *, root: Path | None = None):
    """Coordinate standalone --database with the service without locking SQLite bytes.

    Darwin's flock conflicts with SQLite's own transaction locks on the file.
    Resolve linked ledgers before taking the containing directory lock.
    """
    parent = database.resolve().parent
    return nullcontext() if root is not None and parent.samefile(root) else maintenance_lock(parent)
