"""One-shot, isolated Python entry point. Start with the standard library only."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import signal
import sys
import tempfile
import threading
from contextlib import contextmanager, suppress
from importlib import import_module
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path


@contextmanager
def claim(folder: Path):
    """Exclude late Workers and recovery from one another, even across service restarts."""
    request = folder / "request.json"
    if folder.resolve() != folder or request.is_symlink() or not request.is_file():
        raise ValueError("Missing or unsafe request file.")
    with request.open("rb") as stream:
        if os.name == "nt":
            import msvcrt

            # Use a byte beyond the document so readers can still open it.
            stream.seek(1 << 30)
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def _watch(control: int):
    # The service keeps the write end open for this process's entire lifetime.
    # A closing HTTP connection has no effect on this pipe.
    try:
        os.read(control, 1)
    finally:
        if os.name == "posix" and os.getpgrp() == os.getpid():
            with suppress(OSError):
                os.killpg(os.getpid(), signal.SIGKILL)
        os._exit(1)


def _version(distribution):
    try:
        return version(distribution)
    except PackageNotFoundError:
        return None


def _publish(folder, observation):
    fd, name = tempfile.mkstemp(dir=folder, prefix=".worker-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as file:
            json.dump(observation, file, allow_nan=False)
        os.replace(name, folder / "worker.json")
    finally:
        Path(name).unlink(missing_ok=True)


def _check(environment, command):
    if not (3, 12) <= sys.version_info[:2] < (3, 15):
        return "Worker requires Python 3.12, 3.13 or 3.14."
    if os.path.normcase(sys.executable) != os.path.normcase(command["python_executable"]):
        return "The launched interpreter differs from the selected Worker Python."
    if environment["core_version"] != command["core_version"]:
        return f"Worker requires investorch {command['core_version']} in the selected interpreter."
    if environment["rqalpha_version"] != command["request"]["engine_version"]:
        return f"Worker requires RQAlpha {command['request']['engine_version']} in the selected interpreter."
    return None


def _execute(folder, command, info):
    from investorch.application.backtests import BacktestOperations
    from investorch.backtest.errors import ENGINE_CAUSE
    from investorch.config import CoreConfig
    from investorch.config_schema import BusinessConfig
    from investorch.contracts.rpc import encode_error

    request = command["request"]
    config = CoreConfig(Path(command["root"]), BusinessConfig.model_validate(command["config"]), None)
    if folder != config.backtest_artifact_dir / request["run_id"] or folder.resolve() != folder:
        info["failure"] = "The accepted result directory changed before execution."
        return
    source = folder / "strategy.py"
    if any(p.is_symlink() for p in folder.iterdir()):
        info["failure"] = "Unexpected symlink in the result directory."
        return
    if source.is_symlink() or not source.is_file() or json.loads((folder / "request.json").read_bytes()) != request:
        info["failure"] = "The saved request or entry point changed before execution."
        return
    content = source.read_bytes()
    info["strategy_sha256"] = hashlib.sha256(content).hexdigest()
    if info["strategy_sha256"] != request["strategy_sha256"]:
        info["failure"] = "The saved entry point differs from the submitted bytes."
        return
    # Initialize the installed engine before making local strategy imports available.
    import_module("investorch.backtest.runner")
    parent = (config.workspace_dir / request["strategy_path"]).parent
    if not parent.resolve().is_relative_to(config.workspace_dir):
        info["failure"] = "The strategy import directory has left the Workspace."
        return
    sys.path.extend([str(parent), str(config.workspace_dir)])
    info["stage"] = "executing"
    _publish(folder, info)
    try:
        BacktestOperations(config=config).execute(request, content)
    except Exception as exc:
        error = encode_error(exc)
        # YAML and RQAlpha exceptions can contain configuration or frame locals.
        # The engine adapter already provides a bounded, safe cause.
        for note in error.get("notes", ()):
            if note.startswith(ENGINE_CAUSE):
                error["message"] = note.removeprefix(ENGINE_CAUSE)
        info["error"] = error


def main():
    line = sys.stdin.buffer.readline()
    if not line:
        return
    command = json.loads(line)
    for descriptor in command["descriptors"]:
        os.set_inheritable(descriptor, False)
    control = os.dup(0)
    with open(os.devnull, "rb") as empty:
        os.dup2(empty.fileno(), 0)
    threading.Thread(target=_watch, args=(control,), daemon=True).start()
    folder = Path(command["folder"])
    if folder.resolve() != folder:
        return
    with claim(folder):
        if (folder / "status.json").is_symlink():
            return
        status = json.loads((folder / "status.json").read_bytes())
        if status["run_id"] != command["request"]["run_id"] or status["status"] != "RUNNING":
            return
        info = {
            "pid": os.getpid(),
            "python_executable": sys.executable,
            "python_version": platform.python_version(),
            "core_version": _version("investorch"),
            "rqalpha_version": _version("rqalpha"),
            "stage": "checking",
        }
        _publish(folder, info)
        if failure := _check(info, command):
            info["failure"] = failure
        else:
            try:
                _execute(folder, command, info)
            except ModuleNotFoundError as exc:
                info["failure"] = f"Worker dependency missing: {exc.name}."
            except Exception as exc:
                info["failure"] = f"Worker setup failed ({type(exc).__name__}). Check its installation and saved input."
        info["stage"] = "finished"
        _publish(folder, info)


if __name__ == "__main__":
    main()
