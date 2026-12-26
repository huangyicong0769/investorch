"""Private instance discovery. No arbitrary URL, proxy, or network target is accepted."""

from __future__ import annotations

import json
import os
import platform
import stat
import sys
from dataclasses import asdict, dataclass, field
from pathlib import Path

from investorch.config import write_private
from investorch.contracts.rpc import VERSION, ServiceError

RUNTIME = ".investorch-service"
ENDPOINT = "endpoint.json"


def environment() -> dict:
    return dict(version=VERSION, python=platform.python_version(), python_executable=sys.executable, pid=os.getpid())


def private(path: Path, *, directory: bool = False, create: bool = False):
    if create:
        path.mkdir(mode=0o700, exist_ok=True)
    info = path.lstat()
    if (not stat.S_ISDIR(info.st_mode) if directory else not stat.S_ISREG(info.st_mode)) or (
        os.name != "nt" and (info.st_uid != os.getuid() or info.st_mode & 0o077)
    ):
        raise ServiceError(
            "SERVICE_PERMISSIONS",
            "Check ownership and owner-only permissions on the service runtime directory and endpoint.",
        )


def socket_path(root: Path) -> Path:
    # Keep even deeply nested Workspace roots under Darwin's 104-byte sockaddr_un limit.
    local = root / RUNTIME / "rpc.sock"
    if len(os.fsencode(local)) < 104:
        return local
    info = root.stat()
    return Path("/tmp") / f"investorch-{os.getuid()}-{info.st_dev:x}-{info.st_ino:x}" / "rpc.sock"


@dataclass(frozen=True, slots=True)
class Endpoint:
    pid: int
    started_at: str
    version: str
    port: int | None = None
    token: str | None = field(default=None, repr=False)

    def publish(self, root: Path):
        write_private(root / RUNTIME / ENDPOINT, json.dumps(asdict(self)).encode(), replace=True)

    @classmethod
    def read(cls, root: Path) -> Endpoint | None:
        path = root / RUNTIME / ENDPOINT
        try:
            private(path.parent, directory=True)
            private(path)
            endpoint = cls(**json.loads(path.read_bytes()))
            if os.name == "nt":
                if (
                    not isinstance(endpoint.token, str)
                    or len(endpoint.token) < 32
                    or type(endpoint.port) is not int
                    or not 0 < endpoint.port < 65536
                ):
                    raise ValueError
            elif endpoint.token is not None or endpoint.port is not None:
                raise ValueError
            if (
                type(endpoint.pid) is not int
                or not isinstance(endpoint.version, str)
                or not isinstance(endpoint.started_at, str)
            ):
                raise ValueError
            return endpoint
        except FileNotFoundError:
            return None
        except PermissionError as exc:
            raise ServiceError(
                "SERVICE_PERMISSIONS", "Cannot read the private Core service endpoint. Check ownership and permissions."
            ) from exc
        except (OSError, TypeError, ValueError) as exc:
            raise ServiceError(
                "SERVICE_ENDPOINT_INVALID", "Endpoint is unreadable. Check service status and instance ownership."
            ) from exc
