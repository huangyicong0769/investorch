"""Locate accepted backtests after hot changes to the Workspace output directory."""

from __future__ import annotations

import json
import re
from pathlib import Path

from investorch.backtest.errors import BacktestDataError
from investorch.config import CoreConfig, read_bytes, write_private

CATALOG = ".investorch-backtests.json"
RUN_ID = re.compile(r"[0-9a-f]{32}")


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
    workspace = config.workspace_dir
    directories = _directories(config)
    if config.backtest_artifact_dir not in directories:
        directories.append(config.backtest_artifact_dir)
        names = [p.relative_to(workspace).as_posix() for p in directories]
        catalog = workspace / CATALOG
        write_private(catalog, json.dumps({"directories": names}).encode(), replace=catalog.exists())


def is_run_directory(path: Path) -> bool:
    """Recognize a managed run before excluding a historical directory's contents from backup."""
    if not RUN_ID.fullmatch(path.name) or path.is_symlink() or not path.is_dir():
        return False
    strategy = path / "strategy.py"
    if strategy.is_symlink() or not strategy.is_file():
        return False
    try:
        for name in ("request.json", "status.json"):
            file = path / name
            if file.is_symlink() or not file.is_file():
                return False
            data = json.loads(file.read_bytes())
            if not isinstance(data, dict) or data.get("run_id") != path.name:
                return False
    except (OSError, ValueError, RecursionError):
        return False
    return True
