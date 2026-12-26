"""One detached service process owns a validated local instance for its entire lifetime."""

import argparse
import asyncio
import logging
import os
import secrets
import socket
import stat
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from logging.handlers import RotatingFileHandler
from pathlib import Path

from investorch.config import resolve_root
from investorch.contracts.endpoint import ENDPOINT, RUNTIME, Endpoint, private, socket_path
from investorch.contracts.rpc import VERSION
from investorch.maintenance.instance import open_instance
from investorch.maintenance.lock import InstanceBusy, ledger_lock, maintenance_lock

log = logging.getLogger("investorch.service")


@contextmanager
def listener(root: Path):
    if os.name == "nt":
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            sock.bind(("127.0.0.1", 0))
            yield sock, sock.getsockname()[1], secrets.token_urlsafe(32)
        return
    path = socket_path(root)
    private(path.parent, directory=True, create=True)
    if path.exists() or path.is_symlink():
        if not stat.S_ISSOCK(path.lstat().st_mode):
            raise PermissionError("Unexpected file in socket directory.")
        path.unlink()
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.bind(str(path))
        try:
            path.chmod(0o600)
            yield sock, None, None
        finally:
            path.unlink(missing_ok=True)
            if path.parent != root / RUNTIME:
                with suppress(OSError):
                    path.parent.rmdir()


async def serve(config):
    import uvicorn

    from investorch.service.http import Instance, create_app
    from investorch.service.tasks import TaskManager

    root = config.root
    metadata = root / RUNTIME / ENDPOINT
    metadata.unlink(missing_ok=True)
    with listener(root) as (sock, port, token):
        endpoint = Endpoint(os.getpid(), datetime.now(UTC).isoformat(), VERSION, port, token)
        tasks = TaskManager(config)
        await tasks.start()
        instance = Instance(config, tasks, endpoint)
        server = uvicorn.Server(
            uvicorn.Config(
                create_app(instance),
                log_config=None,
                access_log=False,
                workers=1,
                reload=False,
                proxy_headers=False,
                ws="none",
                lifespan="off",
                timeout_keep_alive=2,
            )
        )
        runner = asyncio.create_task(server.serve(sockets=[sock]))
        shutdown = asyncio.create_task(instance.shutdown.wait())
        try:
            while not server.started and not runner.done():
                await asyncio.sleep(0.01)
            if not runner.done():
                endpoint.publish(root)
                log.info("ready pid=%d", os.getpid())
                await asyncio.wait((runner, shutdown), return_when=asyncio.FIRST_COMPLETED)
                server.should_exit = True
            await runner
        finally:
            metadata.unlink(missing_ok=True)
            shutdown.cancel()
            if instance.drain is None:
                await instance._finish(force=True)
            else:
                await instance.drain
            log.info("stopped pid=%d", os.getpid())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    root = resolve_root(parser.parse_args().root)
    os.umask(0o077)
    try:
        with maintenance_lock(root):
            config = open_instance(root)
            with ledger_lock(config.portfolio_db, root=root):
                runtime = root / RUNTIME
                private(runtime, directory=True, create=True)
                path = runtime / "service.log"
                if path.exists() or path.is_symlink():
                    private(path)
                handler = RotatingFileHandler(path, maxBytes=1_048_576, backupCount=3, encoding="utf-8")
                handler.setFormatter(logging.Formatter("%(asctime)s %(message)s"))
                log.propagate = False
                log.setLevel(logging.INFO)
                log.addHandler(handler)
                try:
                    asyncio.run(serve(config))
                except Exception as exc:
                    log.error("startup or shutdown failure: %s", type(exc).__name__)
                    raise
                finally:
                    handler.close()
    except InstanceBusy:
        return 75
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
