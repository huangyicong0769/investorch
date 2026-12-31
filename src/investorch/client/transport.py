"""Instance discovery before delivery. A sent command is never retried."""

import asyncio
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import httpx

from investorch.config import FILENAME
from investorch.contracts.endpoint import Endpoint, environment, private, socket_path
from investorch.contracts.rpc import PREFIX, VERSION, ServiceError, decode_error
from investorch.maintenance.instance import open_instance
from investorch.maintenance.lock import occupied

START_TIMEOUT = 12.0


def _options(root: Path, endpoint: Endpoint, *, asynchronous=False):
    transport = httpx.AsyncHTTPTransport if asynchronous else httpx.HTTPTransport
    headers = {"x-investorch-version": VERSION, "x-investorch-instance": endpoint.started_at}
    if os.name == "nt":
        url = f"http://127.0.0.1:{endpoint.port}"
        headers["Authorization"] = f"Bearer {endpoint.token}"
        backend = transport(trust_env=False)
    else:
        path = socket_path(root)
        private(path.parent, directory=True)
        url = "http://localhost"
        backend = transport(uds=str(path), trust_env=False)
    return dict(transport=backend, headers=headers, base_url=url + PREFIX + "/", trust_env=False)


def _unpack(response: httpx.Response):
    try:
        data = response.json()
        if not isinstance(data, dict):
            raise ValueError
        if response.is_success and data.keys() == {"data"}:
            return data["data"]
        if response.is_success or data.keys() != {"error"}:
            raise ValueError
        error = decode_error(data["error"])
    except (KeyError, TypeError, ValueError) as exc:
        raise _lost() from exc
    raise error


def _lost() -> ServiceError:
    return ServiceError(
        "OUTCOME_UNKNOWN", "No complete Core receipt. Check the ledger or backtest list before retrying.", exit_code=1
    )


def _post(root, endpoint, route, body, *, timeout=None):
    try:
        with httpx.Client(**_options(root, endpoint), timeout=timeout) as client:
            response = client.post(route, json=body)
    except (httpx.HTTPError, OSError) as exc:
        raise _lost() from exc
    return _unpack(response)


def _launch(root: Path):
    options = (
        {"creationflags": subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP}
        if os.name == "nt"
        else {"start_new_session": True}
    )
    try:
        child = subprocess.Popen(
            [sys.executable, "-I", "-m", "investorch.service", "--root", str(root)],
            cwd=root,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            close_fds=True,
            **options,
        )
    except OSError as exc:
        raise ServiceError(
            "SERVICE_START_FAILED",
            "This host could not launch the Core process. Check permissions and Python installation.",
        ) from exc
    # Reap the independent process if this client outlives it, without holding up client exit.
    threading.Thread(target=child.wait, daemon=True).start()
    return child


def _probe(root: Path):
    endpoint = Endpoint.read(root)
    if endpoint is not None:
        try:
            data = _post(root, endpoint, "service/status", {}, timeout=1.5)
        except ServiceError as exc:
            if exc.code != "OUTCOME_UNKNOWN":
                raise
        else:
            if data["service"]["version"] != VERSION or endpoint.version != VERSION:
                data["state"] = "version_mismatch"
            return data, endpoint
    if root.is_dir() and occupied(root):
        return {
            "state": "unreachable",
            "reason": "Instance is starting, stopping, under maintenance or unreachable.",
        }, None
    return {"state": "stopped", "stale_endpoint": endpoint is not None}, None


def status(root: Path):
    try:
        data, _ = _probe(root)
    except (ServiceError, OSError) as exc:
        data = {"state": "unreachable", "reason": str(exc), "code": getattr(exc, "code", "SERVICE_PERMISSIONS")}
    return {"root": str(root), "client": environment(), "service": None, "queue": None, **data}


def discover(root: Path) -> Endpoint:
    deadline = time.monotonic() + START_TIMEOUT
    child = None
    while True:
        try:
            data, endpoint = _probe(root)
        except ServiceError as exc:
            if exc.code != "SERVICE_ENDPOINT_INVALID":
                raise
            data, endpoint = {"state": "unreachable" if occupied(root) else "stopped"}, None
        if data["state"] == "version_mismatch":
            raise ServiceError(
                "VERSION_MISMATCH", "Core versions differ. Check service status and use service restart."
            )
        if data["state"] == "stopping":
            raise ServiceError("SERVICE_STOPPING", "Core is stopping. Check service status.")
        if endpoint is not None:
            return endpoint
        if data["state"] == "stopped" and child is None:
            # The owner validates SQLite under the instance lock. Opening the database
            # here can drop an embedding application's POSIX locks on that inode.
            if not (root / FILENAME).is_file():
                open_instance(root)
            child = _launch(root)
        if child is not None and child.poll() not in (None, 0, 75):
            open_instance(root)  # Surface actionable initialization and schema errors.
            raise ServiceError(
                "SERVICE_START_FAILED",
                "Core startup failed. Check the service log, host policy and instance permissions.",
            )
        if time.monotonic() >= deadline:
            raise ServiceError(
                "SERVICE_UNAVAILABLE",
                "No ready service. Check maintenance, background process permissions and service status.",
            )
        time.sleep(0.05)


def start(root: Path) -> dict:
    discover(root)
    return status(root)


def stop(root: Path, *, wait=False, force=False) -> dict:
    if wait and force:
        raise ValueError("Choose wait or force.")
    data, endpoint = _probe(root)
    if data["state"] == "stopped":
        return status(root)
    if endpoint is None:
        raise ServiceError("SERVICE_UNAVAILABLE", data["reason"])
    _post(root, endpoint, "service/stop", {"wait": wait, "force": force}, timeout=10)
    deadline = time.monotonic() + 30
    while occupied(root):
        current = Endpoint.read(root)
        if current is not None and current != endpoint:
            raise ServiceError("INSTANCE_CHANGED", "Another service started during shutdown. Inspect service status.")
        if not wait and time.monotonic() >= deadline:
            raise ServiceError("SERVICE_STOPPING", "Shutdown is still in progress. Inspect service status.")
        time.sleep(0.05)
    return status(root)


def restart(root: Path, *, wait=False, force=False):
    stop(root, wait=wait, force=force)
    return start(root)


def call(root: Path, route: str, body: dict):
    return _post(root, discover(root), route, body)


async def async_call(root: Path, route: str, body: dict):
    endpoint = await asyncio.to_thread(discover, root)
    try:
        async with httpx.AsyncClient(**_options(root, endpoint, asynchronous=True), timeout=None) as client:
            response = await client.post(route, json=body)
    except (httpx.HTTPError, OSError) as exc:
        raise _lost() from exc
    return _unpack(response)
