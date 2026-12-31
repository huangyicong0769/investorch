"""One asyncio loop owns FIFO admission, process handles and all task state transitions."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import signal
import sys
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from investorch.application.artifacts import RUN_ID, artifact_directories, remember_directory
from investorch.application.backtests import BacktestOperations, _read_object, _write_json
from investorch.backtest.errors import BacktestDataError
from investorch.backtest.parameters import BacktestOverrides
from investorch.config import CoreConfig
from investorch.contracts.rpc import VERSION, ServiceError, decode_error, encode_error
from investorch.maintenance.lock import inherited_descriptors
from investorch.service import worker

log = logging.getLogger("investorch.service")

_ACTIVE = {"QUEUED", "RUNNING"}
_FINAL = {"SUCCEEDED", "FAILED", "CANCELLED", "INTERRUPTED"}


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _read(folder: Path, name: str) -> dict | None:
    path = folder / name
    if folder.resolve() != folder or path.is_symlink() or (path.exists() and not path.is_file()):
        raise BacktestDataError(f"Unsafe backtest file {name}")
    return _read_object(path) if path.is_file() else None


def _status(folder: Path) -> dict | None:
    data = _read(folder, "status.json")
    if data is None:
        return None
    if (
        data.get("run_id") != folder.name
        or not isinstance(data.get("status"), str)
        or data["status"] not in _ACTIVE | _FINAL
    ):
        raise BacktestDataError("Invalid saved backtest status.")
    if data["status"] == "RUNNING":
        data["worker"] = None
        with suppress(BacktestDataError):
            data["worker"] = _environment(folder)
    return data


def _environment(folder: Path) -> dict | None:
    observation = _read(folder, "worker.json")
    if observation is None:
        return None
    # Only scalar process observations belong in service status and doctor.
    # Never forward an arbitrary object from the Workspace or its error envelope.
    result = {}
    if type(pid := observation.get("pid")) is int and pid > 0:
        result["pid"] = pid
    if (
        isinstance(path := observation.get("python_executable"), str)
        and Path(path).is_absolute()
        and path.isprintable()
    ):
        result["python_executable"] = path
    for key in ("python_version", "core_version", "rqalpha_version"):
        version = observation.get(key)
        if version is None or (isinstance(version, str) and re.fullmatch(r"[0-9][a-zA-Z0-9.+_-]{0,63}", version)):
            result[key] = version
    if isinstance(digest := observation.get("strategy_sha256"), str) and re.fullmatch(r"[0-9a-f]{64}", digest):
        result["strategy_sha256"] = digest
    if (stage := observation.get("stage")) in ("checking", "executing", "finished"):
        result["stage"] = stage
    return result


def _save(folder: Path, status: dict) -> dict:
    if folder.resolve() != folder:
        raise BacktestDataError("The backtest directory changed while the task was active.")
    _write_json(folder / "status.json", status)
    return status


def _finish(folder: Path, status: dict, terminal: str, error: dict | None = None) -> dict:
    return _save(folder, {**status, "status": terminal, "finished_at": _now(), "error": error})


def _history(config: CoreConfig, *, recovering: bool = False):
    for directory in artifact_directories(config):
        if not directory.is_dir():
            continue
        for folder in directory.iterdir():
            if not RUN_ID.fullmatch(folder.name) or folder.is_symlink() or not folder.is_dir():
                continue
            try:
                data = _status(folder)
            except BacktestDataError:
                if not recovering:
                    raise
                # A damaged historical artifact must not disable unrelated ledger operations.
                log.warning("skipped unreadable task record during recovery")
                continue
            if data:
                yield folder, data


def _locate(config: CoreConfig, run_id: str) -> Path:
    if not RUN_ID.fullmatch(run_id):
        raise ValueError("run_id must be the 32-character hexadecimal ID returned by a backtest")
    for directory in artifact_directories(config):
        folder = directory / run_id
        if folder.is_symlink():
            raise BacktestDataError("Backtest directory cannot be a symlink")
        if folder.is_dir():
            return folder
    raise FileNotFoundError("No saved backtest with this run_id")


@dataclass
class _Job:
    config: CoreConfig
    folder: Path
    request: dict
    status: dict
    task: asyncio.Task | None = None
    process: asyncio.subprocess.Process | None = None
    cancelling: bool = False

    def stop(self):
        process = self.process
        if process is None:
            self.cancelling = True
        elif process.returncode is None:
            self.cancelling = True
            with suppress(ProcessLookupError):
                if os.name == "posix":
                    with suppress(PermissionError):
                        os.killpg(process.pid, signal.SIGKILL)
                        return
                # Some hosts permit terminating a direct child only.
                process.kill()


class TaskManager:
    def __init__(self, config: CoreConfig):
        self._config = config
        self._pending: dict[str, _Job] = {}
        self._running: dict[str, _Job] = {}
        self._closing = False
        self._last_worker = None

    async def start(self) -> None:
        """Fence any previous writer before publishing a recovered terminal status."""
        for folder, data in _history(self._config, recovering=True):
            if data["status"] not in _ACTIVE:
                continue
            deadline = asyncio.get_running_loop().time() + 10
            while True:
                try:
                    with worker.claim(folder):
                        _finish(folder, data, "INTERRUPTED")
                        log.info("recovered interrupted task")
                    break
                except (BlockingIOError, PermissionError) as exc:
                    if asyncio.get_running_loop().time() > deadline:
                        raise ServiceError(
                            "WORKER_BUSY", "Wait for the previous Worker to exit before restarting."
                        ) from exc
                    await asyncio.sleep(0.05)

    def configure(self, config: CoreConfig) -> None:
        self._config = config
        self._pump()

    def diagnostics(self) -> dict:
        last = self._last_worker
        for job in reversed(self._running.values()):
            with suppress(BacktestDataError, OSError):
                if observation := _environment(job.folder):
                    last = observation
                    break
        return {
            "running": len(self._running),
            "queued": len(self._pending),
            "max_workers": self._config["backtest.max_workers"],
            "max_pending": self._config["backtest.max_pending"],
            "python_executable": self._config["backtest.python_executable"],
            "worker": last,
        }

    async def submit(
        self,
        strategy_path: str,
        start_date: str,
        end_date: str,
        initial_cash: float | None = None,
        benchmark: str | None = None,
        parameters: BacktestOverrides | None = None,
    ) -> dict:
        # No yield between the capacity check and publication. A pending limit
        # of zero still accepts jobs that can start immediately.
        config = self._config
        if self._closing:
            raise ServiceError("SERVICE_STOPPING", "Core is draining its current tasks.")
        if (
            len(self._running) >= config["backtest.max_workers"]
            and len(self._pending) >= config["backtest.max_pending"]
        ):
            raise ServiceError("BACKTEST_QUEUE_FULL", "No backtest slot is available. Check backtest list.")
        request = BacktestOperations(config=config).prepare(
            strategy_path, start_date, end_date, initial_cash, benchmark, parameters
        )
        remember_directory(config)
        run_id = request["run_id"]
        folder = config.backtest_artifact_dir / run_id
        data = _save(
            folder,
            {
                "run_id": run_id,
                "status": "QUEUED",
                "created_at": request["created_at"],
                "started_at": None,
                "finished_at": None,
                "python_executable": config["backtest.python_executable"] or sys.executable,
                "worker": None,
                "error": None,
            },
        )
        job = self._pending[run_id] = _Job(config, folder, request, data)
        self._pump()
        return job.status.copy()

    def _pump(self):
        while self._pending and len(self._running) < self._config["backtest.max_workers"]:
            run_id = next(iter(self._pending))
            job = self._pending.pop(run_id)
            job.status = _save(job.folder, {**job.status, "status": "RUNNING", "started_at": _now()})
            self._running[run_id] = job
            job.task = asyncio.create_task(self._run(job))

    async def _launch(self, job: _Job):
        executable = job.status["python_executable"]
        if not Path(executable).is_absolute() or not Path(executable).is_file() or not os.access(executable, os.X_OK):
            raise OSError("Invalid Worker interpreter")
        descriptors = inherited_descriptors()
        command = {
            "folder": str(job.folder),
            "root": str(job.config.root),
            "request": job.request,
            "config": job.config.public(),
            "core_version": VERSION,
            "python_executable": executable,
            "descriptors": descriptors,
        }
        process = job.process = await asyncio.create_subprocess_exec(
            executable,
            "-I",
            str(Path(worker.__file__).resolve()),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
            cwd=job.config.workspace_dir,
            start_new_session=os.name == "posix",
            pass_fds=descriptors,
        )
        log.info("Worker started pid=%d", process.pid)
        try:
            if job.cancelling:
                job.stop()
            else:
                process.stdin.write(json.dumps(command, allow_nan=False).encode() + b"\n")
                with suppress(BrokenPipeError, ConnectionResetError):
                    await process.stdin.drain()
            await process.wait()
        finally:
            if process.returncode is None:
                job.stop()
                await process.wait()
            process.stdin.close()
            log.info("Worker exited pid=%d code=%d", process.pid, process.returncode)

    async def _run(self, job: _Job):
        run_id = job.request["run_id"]
        terminal = "FAILED"
        error = None
        try:
            if not job.cancelling:
                await self._launch(job)
            outcome = _read(job.folder, "worker.json") or {}
            if outcome:
                job.status["worker"] = self._last_worker = _environment(job.folder)
            if job.cancelling:
                terminal = "CANCELLED"
            elif job.process.returncode != 0 or outcome.get("stage") != "finished":
                raise ServiceError(
                    "WORKER_EXITED",
                    f"Worker exited without a complete result (exit code {job.process.returncode}).",
                    exit_code=5,
                    details={"run_id": run_id},
                )
            elif "failure" in outcome:
                raise ServiceError("WORKER_UNAVAILABLE", outcome["failure"], exit_code=5, details={"run_id": run_id})
            elif "error" in outcome:
                error = outcome["error"]
            else:
                terminal = "SUCCEEDED"
        except asyncio.CancelledError:
            terminal = "INTERRUPTED"
            raise
        except Exception as exc:
            if isinstance(exc, OSError):
                exc = ServiceError(
                    "WORKER_UNAVAILABLE",
                    "Cannot launch Worker. Check backtest.python_executable and its permissions.",
                    exit_code=5,
                    details={"run_id": run_id},
                )
            error = encode_error(exc)
        finally:
            self._running.pop(run_id)
            try:
                job.status = _finish(job.folder, job.status, terminal, error)
            finally:
                self._pump()

    async def status(self, run_id: str) -> dict:
        data = _status(_locate(self._config, run_id))
        if data is None:
            raise FileNotFoundError("This historical run predates task status. Use backtest show.")
        if data["status"] in _ACTIVE and run_id not in self._running and run_id not in self._pending:
            raise BacktestDataError("Task state was not saved correctly. Check the backtest directory and restart.")
        return data

    async def list(self) -> dict:
        def collect(config):
            return sorted((data for _, data in _history(config)), key=lambda d: d.get("created_at", ""), reverse=True)

        return {"runs": await asyncio.to_thread(collect, self._config)}

    async def cancel(self, run_id: str) -> dict:
        if job := self._pending.pop(run_id, None):
            return _finish(job.folder, job.status, "CANCELLED")
        if job := self._running.get(run_id):
            if not job.cancelling:
                job.stop()
            await asyncio.shield(job.task)
        return await self.status(run_id)

    async def show(self, run_id: str) -> dict:
        config = self._config
        folder = _locate(config, run_id)
        data = _status(folder)
        partial = data is not None and data["status"] != "SUCCEEDED"
        saved = await asyncio.to_thread(
            BacktestOperations(config=config).show, run_id, directory=folder.parent, partial=partial
        )
        if data:
            saved.update(status=data["status"], worker=data["worker"], error=data["error"])
        return saved

    async def result(self, run_id: str) -> dict:
        data = await self.status(run_id)
        if data["status"] == "FAILED" and data["error"]:
            raise decode_error(data["error"])
        if data["status"] != "SUCCEEDED":
            raise ServiceError(
                "BACKTEST_" + data["status"], f"Backtest is {data['status']}.", exit_code=5, details={"run_id": run_id}
            )
        saved = await self.show(run_id)
        saved.pop("request")
        return saved

    async def close(self, force: bool = False) -> None:
        self._closing = True
        if force:
            for run_id in tuple(self._pending):
                await self.cancel(run_id)
            for job in self._running.values():
                if not job.cancelling:
                    job.stop()
        while self._running:
            await asyncio.gather(*(asyncio.shield(job.task) for job in self._running.values()))
