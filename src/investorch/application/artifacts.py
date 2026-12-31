"""Locate accepted backtests after hot changes to the Workspace output directory."""

from __future__ import annotations

import json
import re
from pathlib import Path
from threading import Lock

from investorch.backtest.errors import BacktestDataError
from investorch.config import CoreConfig, read_bytes, write_private

CATALOG = ".investorch-backtests.json"
RUN_ID = re.compile(r"[0-9a-f]{32}")
_CATALOG_LOCK = Lock()


def _directories(config: CoreConfig) -> list[Path]:
    workspace = config.workspace_dir
    raw = read_bytes(workspace / CATALOG, follow_links=False)
    if raw is None:
        return []
    try:
        data = json.loads(raw)
        if not isinstance(data, dict) or set(data) != {"directories"} or not isinstance(data["directories"], list):
            raise ValueError
        result = []
        for name in data["directories"]:
            if not isinstance(name, str) or not name or Path(name).is_absolute():
                raise ValueError
            path = workspace / name
            if path.resolve() != path or path.relative_to(workspace).as_posix() != name:
                raise ValueError
            if path.exists() and not path.is_dir():
                raise ValueError
            result.append(path)
        return result
    except (ValueError, OSError, RuntimeError) as exc:
        raise BacktestDataError(f"Invalid {CATALOG}. Check the recorded Workspace directories.") from exc


def artifact_directories(config: CoreConfig) -> tuple[Path, ...]:
    """Return distinct canonical directories, starting with the effective one."""
    return tuple(dict.fromkeys((config.backtest_artifact_dir, *_directories(config))))


def remember_directory(config: CoreConfig) -> None:
    """Record only the relative directory name, independently of the number of runs."""
    # The settings writer and the first admission can discover the same
    # directory concurrently. Publish their common catalog only once.
    with _CATALOG_LOCK:
        workspace = config.workspace_dir
        directories = _directories(config)
        if config.backtest_artifact_dir not in directories:
            directories.append(config.backtest_artifact_dir)
            names = [p.relative_to(workspace).as_posix() for p in directories]
            catalog = workspace / CATALOG
            write_private(catalog, json.dumps({"directories": names}).encode(), replace=catalog.exists())


def remember_legacy_directory(config: CoreConfig) -> None:
    """Preserve pre-service history on the first change of output directory."""
    directory = config.backtest_artifact_dir
    if directory.is_dir() and directory not in _directories(config) and any(map(is_run_directory, directory.iterdir())):
        remember_directory(config)


def is_run_directory(path: Path) -> bool:
    """Recognize managed runs and earlier RQAlpha results before excluding either from backup."""
    if not RUN_ID.fullmatch(path.name) or path.is_symlink() or not path.is_dir():
        return False

    def regular(name: str) -> bool:
        file = path / name
        return not file.is_symlink() and file.is_file()

    def document(name: str) -> dict:
        if regular(name):
            value = json.loads((path / name).read_bytes())
            if isinstance(value, dict):
                return value
        raise ValueError

    try:
        request = document("request.json")
        if (
            not regular("strategy.py")
            or request.get("run_id") != path.name
            or request.get("engine") != "rqalpha"
            or not isinstance(request.get("engine_version"), str)
            or not isinstance(request.get("runtime"), dict)
        ):
            return False
        status = path / "status.json"
        if status.exists() or status.is_symlink():
            return document("status.json").get("run_id") == path.name

        # Older results have a summary or a failed diagnostic and paired log.
        if regular("diagnostics.json"):
            if not regular("execution.log"):
                return False
            if document("diagnostics.json").get("status") == "failed":
                return True
        document("summary.json")
        return True
    except (OSError, ValueError, RecursionError):
        return False
