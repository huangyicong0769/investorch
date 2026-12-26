"""Catch accidental reintroduction of client or engine dependencies at import time."""

import ast
import os
import subprocess
import sys
from importlib.util import resolve_name
from pathlib import Path

import pytest

from investorch import portfolio

SRC = Path(__file__).resolve().parents[2] / "src/investorch"
CLIENTS = {"investorch_harness", "openai", "agents", "fastapi", "textual", "uvicorn", "mcp"}


def modules(path):
    package = ".".join(path.parent.relative_to(SRC.parent).parts)
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            yield from (item.name for item in node.names)
        elif isinstance(node, ast.ImportFrom):
            module = resolve_name("." * node.level + (node.module or ""), package)
            if module == "investorch":
                yield from (f"{module}.{item.name}" for item in node.names)
            elif module == "investorch.portfolio":
                # A re-exported writer has the same owner as a direct import from storage.
                for item in node.names:
                    member = getattr(portfolio, item.name, None)
                    yield getattr(member, "__module__", f"{module}.{item.name}")
            else:
                yield module


def test_source_import_boundaries():
    for source in SRC.rglob("*.py"):
        names = set(modules(source))
        allowed = {"fastapi", "uvicorn"} if source.parent == SRC / "service" else set()
        assert not {name.split(".")[0] for name in names} & (CLIENTS - allowed), source
        if source.is_relative_to(SRC / "cli"):
            forbidden = {
                "investorch.portfolio",
                "investorch.portfolio.*",
                "investorch.portfolio.storage",
                "investorch.portfolio.ledger",
            }
            assert not names & forbidden, source
        if source.parent == SRC / "portfolio" and source.name in {"domain.py", "ledger.py", "basis.py"}:
            assert not names - {
                "__future__",
                "json",
                "copy",
                "dataclasses",
                "datetime",
                "decimal",
                "enum",
                "fractions",
                "pathlib",
                "collections.abc",
                "typing",
                "investorch.portfolio.basis",
                "investorch.portfolio.domain",
            }, source
        if not source.is_relative_to(SRC / "cli") and source != SRC / "__main__.py":
            assert not {name for name in names if name == "investorch.cli" or name.startswith("investorch.cli.")}, (
                source
            )


@pytest.mark.parametrize(
    "module", ["investorch", "investorch.api", "investorch.application.portfolios", "investorch.cli"]
)
def test_each_public_import_is_independent_and_read_only(tmp_path, module):
    program = """import importlib, os, sys
before=os.getcwd()
importlib.import_module(sys.argv[1])
assert os.getcwd()==before
assert not set(sys.modules).intersection(sys.argv[2:])
"""
    subprocess.run(
        [sys.executable, "-I", "-c", program, module, *sorted(CLIENTS), "rqalpha", "pandas", "numpy"],
        cwd=tmp_path,
        env={**os.environ, "HOME": str(tmp_path)},
        check=True,
        timeout=15,
    )
    assert not list(tmp_path.iterdir())
