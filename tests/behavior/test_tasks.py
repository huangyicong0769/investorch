"""Exercise FIFO scheduling, interpreter selection, cancellation and owner death."""

from __future__ import annotations

import asyncio
import csv
import hashlib
import importlib.util
import json
import os
import signal
import subprocess
import sys
from contextlib import asynccontextmanager
from dataclasses import replace
from importlib.metadata import version
from pathlib import Path

import pytest

from investorch.api import AsyncClient, init_core
from investorch.application.artifacts import artifact_directories, is_run_directory
from investorch.backtest.errors import BacktestDataError, BacktestStrategyError
from investorch.config import CoreConfig
from investorch.config_schema import BusinessConfig
from investorch.contracts.rpc import VERSION, ServiceError
from investorch.service.tasks import TaskManager
from tests.support.synthetic_bundle import STRATEGY, write_synthetic_bundle

DATES = ("2025-01-06", "2025-01-10")
BLOCK = """import time
from pathlib import Path

def init(context):
    Path("entered").touch()
    while not Path("release").exists():
        time.sleep(.05)
"""


def _update(config: CoreConfig, **changes) -> CoreConfig:
    values = config.public()
    values["backtest"].update(changes)
    return replace(config, _values=BusinessConfig.model_validate(values))


@pytest.fixture
def config(tmp_path, tmp_path_factory, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("MPLCONFIGDIR", str(tmp_path_factory.getbasetemp() / ".mpl-cache"))
    data = tmp_path / ".rqalpha"
    data.mkdir()
    (data / "config.yml").write_text("base:\n  rqdatac_uri: disabled\n", encoding="utf-8")
    config = _update(init_core(root=tmp_path / "root"), max_workers=1, max_pending=2)
    (config.workspace_dir / "strategy.py").write_text(STRATEGY, encoding="utf-8")
    (config.workspace_dir / "block.py").write_text(BLOCK, encoding="utf-8")
    write_synthetic_bundle(config.rqalpha_bundle_dir)
    return config


async def _until(check):
    async with asyncio.timeout(120):
        while not check():
            await asyncio.sleep(0.05)


async def _submit(manager, name="strategy.py"):
    return (await manager.submit(name, *DATES))["run_id"]


async def _assert_rejected_without_allocating_run(manager, artifact_dir):
    # A rejected submission could leave a directory without status.json, invisible to list().
    before = set(artifact_dir.iterdir())
    with pytest.raises(ServiceError) as error:
        await _submit(manager)
    assert error.value.code == "BACKTEST_QUEUE_FULL"
    assert set(artifact_dir.iterdir()) == before


async def test_fifo_capacity_live_resize_and_reap_before_confirming_cancel(config):
    manager = TaskManager(config)
    await manager.start()
    try:
        first = await _submit(manager, "block.py")
        second = await _submit(manager, "block.py")
        third = await _submit(manager)
        assert (await manager.status(first))["status"] == "RUNNING"
        assert (await manager.status(second))["status"] == "QUEUED"
        await _assert_rejected_without_allocating_run(manager, config.backtest_artifact_dir)
        assert sorted(run["run_id"] for run in (await manager.list())["runs"]) == sorted([first, second, third])
        assert (await manager.cancel(third))["status"] == "CANCELLED"
        fourth = await _submit(manager)
        await _until((config.workspace_dir / "entered").exists)
        pid = (await manager.status(first))["worker"]["pid"]
        manager.configure(_update(config, max_workers=2, max_pending=0))
        assert (await manager.status(second))["status"] == "RUNNING"
        assert (await manager.status(fourth))["status"] == "QUEUED"
        manager.configure(_update(config, max_workers=1, max_pending=0))
        assert manager.diagnostics()["running"] == 2
        assert manager.diagnostics()["queued"] == 1
        await _assert_rejected_without_allocating_run(manager, config.backtest_artifact_dir)
        cancelled, repeated = await asyncio.gather(manager.cancel(first), manager.cancel(first))
        assert cancelled == repeated
        assert cancelled["status"] == "CANCELLED" and cancelled["worker"]["pid"] == pid
        if os.name == "posix":
            with pytest.raises(ProcessLookupError):
                os.kill(pid, 0)
        assert (await manager.status(fourth))["status"] == "QUEUED"
        assert (await manager.show(first))["status"] == "CANCELLED"
        await manager.close(force=True)
        assert (await manager.cancel(second))["status"] == "CANCELLED"
        assert (await manager.status(fourth))["status"] == "CANCELLED"
    finally:
        await manager.close(force=True)


async def test_zero_pending_allows_only_immediate_starts(config):
    manager = TaskManager(_update(config, max_workers=1, max_pending=0))
    await manager.start()
    try:
        first = await _submit(manager, "block.py")
        assert (await manager.status(first))["status"] == "RUNNING"
        assert manager.diagnostics()["queued"] == 0
        await _assert_rejected_without_allocating_run(manager, config.backtest_artifact_dir)

        assert (await manager.cancel(first))["status"] == "CANCELLED"
        second = await _submit(manager)
        assert (await manager.status(second))["status"] == "RUNNING"
    finally:
        await manager.close(force=True)


async def test_lowering_concurrency_lets_running_jobs_finish_before_queued_work(config):
    workspace = config.workspace_dir
    (workspace / "second.py").write_text(
        BLOCK.replace("entered", "second-entered").replace("release", "second-release"), encoding="utf-8"
    )
    manager = TaskManager(_update(config, max_workers=2))
    await manager.start()
    try:
        first = await _submit(manager, "block.py")
        second = await _submit(manager, "second.py")
        queued = await _submit(manager)
        await _until((workspace / "entered").exists)
        await _until((workspace / "second-entered").exists)
        assert (await manager.status(queued))["status"] == "QUEUED"

        manager.configure(_update(config, max_workers=1))
        (workspace / "release").touch()
        async with asyncio.timeout(120):
            while (finished := await manager.status(first))["status"] == "RUNNING":
                await asyncio.sleep(0.05)
        assert finished["status"] == "SUCCEEDED"
        assert (await manager.status(second))["status"] == "RUNNING"
        assert (await manager.status(queued))["status"] == "QUEUED"

        (workspace / "second-release").touch()
        await manager.close()
        assert (await manager.status(second))["status"] == "SUCCEEDED"
        assert (await manager.status(queued))["status"] == "SUCCEEDED"
    finally:
        await manager.close(force=True)


async def test_entry_snapshot_uses_resolved_defaults_and_current_sibling_dependencies(config):
    # Distinguish the submitted default from both the factory value and the later setting.
    initial_cash = 345678
    assert initial_cash != config["backtest.default_initial_cash"]
    slippage = 0.001
    assert slippage != config["backtest.slippage"]
    # Different values make swapped price and volume limits visible in the engine.
    config = _update(config, default_initial_cash=initial_cash, slippage=slippage, price_limit=True, volume_limit=False)
    manager = TaskManager(config)
    workspace = config.workspace_dir
    entry = workspace / "research" / "original.py"
    entry.parent.mkdir()
    helper = entry.with_name("helper_local.py")
    helper.write_text("size = 300\n", encoding="utf-8")
    resource = entry.with_name("factor.txt")
    resource.write_text("3", encoding="utf-8")
    source = (
        "import helper_local, pathlib, sys\n"
        "here = pathlib.Path(sys._getframe().f_code.co_filename)\n"
        "assert here.name == 'original.py'\n"
        "factor = int(here.with_name('factor.txt').read_text())\n"
        "__config__ = {'extra': {'context_vars': {'turn': 0}}}\n"
        + STRATEGY.replace("context.turn = 0", "pass").replace("100", "helper_local.size * factor")
    )
    entry.write_text(source, encoding="utf-8")
    await manager.start()
    try:
        blocked = await _submit(manager, "block.py")
        queued = await _submit(manager, "research/original.py")
        assert (await manager.status(queued))["status"] == "QUEUED"
        entry.write_text(STRATEGY.replace("100", "200"), encoding="utf-8")
        helper.write_text("size = 100\n", encoding="utf-8")
        resource.write_text("1", encoding="utf-8")
        updated = _update(
            config,
            artifact_dir="new/output",
            default_initial_cash=23456,
            slippage=0.002,
            python_executable=str(workspace / "missing"),
        )
        manager.configure(updated)
        await manager.cancel(blocked)
        later = await _submit(manager)
        await manager.close()
    finally:
        await manager.close(force=True)
    reopened = TaskManager(updated)
    await reopened.start()
    saved = await reopened.show(queued)
    assert saved["status"] == "SUCCEEDED", saved["error"]
    assert saved["request"]["submitted"]["initial_cash"] is None
    assert saved["request"]["initial_cash"] == initial_cash
    assert saved["request"]["runtime"]["slippage"] == slippage
    assert saved["engine_runtime"]["config"]["slippage"] == slippage
    assert saved["engine_runtime"]["config"]["price_limit"] is True
    assert saved["engine_runtime"]["config"]["volume_limit"] is False
    assert saved["summary"]["STOCK"] == initial_cash
    assert saved["summary"]["strategy_file"] == "research/original.py"
    assert saved["summary"]["strategy_name"] == "original"
    assert saved["worker"]["strategy_sha256"] == hashlib.sha256(source.encode()).hexdigest()
    assert saved["worker"]["python_executable"] == sys.executable
    assert saved["request"]["strategy_sha256"] == saved["worker"]["strategy_sha256"]
    with (workspace / saved["artifacts"]["trades"]).open(newline="", encoding="utf-8") as stream:
        assert [row["last_quantity"] for row in csv.DictReader(stream)] == ["100", "100"]
    assert is_run_directory(config.backtest_artifact_dir / queued)
    assert artifact_directories(updated) == (updated.backtest_artifact_dir, config.backtest_artifact_dir)
    assert len((await reopened.list())["runs"]) == 3
    later_request = (await reopened.show(later))["request"]
    assert later_request["initial_cash"] == 23456
    assert later_request["runtime"]["slippage"] == 0.002
    with pytest.raises(ServiceError, match="python_executable"):
        await reopened.result(later)
    assert (await reopened.status(later))["worker"] is None
    completed = await reopened.status(queued)
    assert completed["status"] == "SUCCEEDED"
    assert await reopened.cancel(queued) == completed
    assert await reopened.status(queued) == completed


async def test_changed_copy_is_rejected_and_errors_keep_original_path(config):
    manager = TaskManager(config)
    await manager.start()
    first = await _submit(manager)
    (config.backtest_artifact_dir / first / "strategy.py").write_text("raise AssertionError()", encoding="utf-8")
    strategy = config.workspace_dir / "bad.py"
    strategy.write_text("def init(context):\n    raise RuntimeError('fixture')\n", encoding="utf-8")
    failed = await _submit(manager, "bad.py")
    strategy.unlink()
    await manager.close()
    with pytest.raises(ServiceError, match="submitted bytes"):
        await manager.result(first)
    with pytest.raises(BacktestStrategyError, match=r"bad\.py:2"):
        await manager.result(failed)
    assert (await manager.show(failed))["diagnostics"]["status"] == "failed"
    (config.workspace_dir / ".investorch-backtests.json").write_text('{"directories":["../escape"]}', encoding="utf-8")
    with pytest.raises(BacktestDataError):
        await manager.status(first)


@asynccontextmanager
async def _service_in_a(client):
    # Inspect the actual service interpreter after it has run both Workers.
    program = """from importlib.util import find_spec
from investorch.service.__main__ import main

code = main()
if find_spec("only_in_b") is not None:
    raise SystemExit("Service A can import the B-only module")
raise SystemExit(code)
"""
    owner = await asyncio.create_subprocess_exec(
        sys.executable, "-I", "-c", program, "--root", str(client.root), cwd=client.root
    )
    try:
        async with asyncio.timeout(20):
            while (status := await client.service.status())["state"] != "running":
                assert owner.returncode is None, "Service A exited during startup"
                await asyncio.sleep(0.05)
        assert status["service"]["pid"] == owner.pid
        try:
            yield status["service"]
        finally:
            await client.service.stop(force=True)
        assert await asyncio.wait_for(owner.wait(), timeout=10) == 0, "Service A failed its isolation check"
    finally:
        if owner.returncode is None:
            owner.kill()
            await owner.wait()


async def test_two_interpreters_missing_core_and_no_fallback(config, tmp_path):
    # An independent B environment can be provided for release qualification.
    # CI can share read-only dependencies and add one local module offline.
    empty = tmp_path / "empty"
    subprocess.run(["uv", "venv", "--python", sys.executable, str(empty)], check=True)
    binary = Path("Scripts/python.exe" if os.name == "nt" else "bin/python")
    chosen = os.environ.get("INVESTORCH_TEST_WORKER_PYTHON")
    if chosen is None:
        second = tmp_path / "second"
        subprocess.run(["uv", "venv", "--python", sys.executable, str(second)], check=True)
        python = second / binary
        site = Path(
            subprocess.check_output(
                [python, "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"], text=True
            ).strip()
        )
        import sysconfig

        (site / "runtime.pth").write_text(
            f"import site; site.addsitedir({sysconfig.get_path('purelib')!r})\n", encoding="utf-8"
        )
        (site / "only_in_b.py").write_text("shares = 100\n", encoding="utf-8")
    else:
        python = Path(chosen)
    version_b = subprocess.check_output([python, "-I", "--version"], text=True, timeout=15).strip()
    assert importlib.util.find_spec("only_in_b") is None
    (config.workspace_dir / "uses_b.py").write_text(
        "from only_in_b import shares\n" + STRATEGY.replace("100", "shares"), encoding="utf-8"
    )
    (config.workspace_dir / "uses_a.py").write_text(
        "from importlib.util import find_spec\n"
        "if find_spec('only_in_b') is not None:\n"
        "    raise RuntimeError('Worker A can import the B-only module')\n" + STRATEGY,
        encoding="utf-8",
    )
    client = AsyncClient(config.root)
    async with _service_in_a(client) as service:
        await client.settings.update_many({"backtest.python_executable": str(python), "backtest.max_workers": 1})
        isolated = (await client.backtests.submit("uses_b.py", *DATES))["run_id"]
        await client.settings.update_many({}, reset_keys=["backtest.python_executable"])
        original = (await client.backtests.submit("uses_a.py", *DATES))["run_id"]
        await client.settings.update_many({"backtest.python_executable": str(empty / binary)})
        missing = (await client.backtests.submit("strategy.py", *DATES))["run_id"]
        status = await client.backtests.wait(missing, timeout=120)
        from_b = await client.backtests.show(isolated)
        from_a = await client.backtests.show(original)
        assert from_b["status"] == "SUCCEEDED", from_b["error"]
        assert from_a["status"] == "SUCCEEDED", from_a["error"]
        assert service["python"] == sys.version.split()[0]
        assert from_a["worker"]["python_version"] == service["python"]
        assert from_b["worker"]["python_version"] == version_b.removeprefix("Python ")
        # The selection recorded on each completed task survives later changes to the default.
        assert (await client.backtests.status(isolated))["python_executable"] == str(python)
        assert (await client.backtests.status(original))["python_executable"] == sys.executable
        assert from_b["worker"]["python_executable"] == str(python)
        assert from_a["worker"]["python_executable"] == service["python_executable"] == sys.executable
        assert len({from_a["worker"]["pid"], from_b["worker"]["pid"], service["pid"], os.getpid()}) == 4
        assert from_b["worker"]["core_version"] == from_a["worker"]["core_version"] == VERSION
        for run in (from_b, from_a):
            assert run["worker"]["rqalpha_version"] == run["request"]["engine_version"] == version("rqalpha")
        assert from_b["summary"]["cash"] == from_a["summary"]["cash"]
        assert status["python_executable"] == str(empty / binary)
        assert status["worker"]["python_version"] == service["python"]
        assert status["worker"]["python_executable"] == str(empty / binary)
        assert status["worker"]["core_version"] is None
        assert status["status"] == "FAILED" and "requires investorch" in status["error"]["message"]
        assert (await client.service.status())["service"] == service


async def test_crash_recovery_fences_the_writer_and_preserves_legacy_runs(config):
    legacy = config.backtest_artifact_dir / ("a" * 32)
    legacy.mkdir(parents=True)
    (legacy / "request.json").write_text("{}", encoding="utf-8")
    client = AsyncClient(config.root)
    await client.settings.update_many({"backtest.max_workers": 1})
    try:
        running = (await client.backtests.submit("block.py", *DATES))["run_id"]
        queued = (await client.backtests.submit("strategy.py", *DATES))["run_id"]
        await _until((config.workspace_dir / "entered").exists)
        owner = (await client.service.status())["service"]["pid"]
        entries = (await client.backtests.list())["runs"]
        assert {entry["status"] for entry in entries} == {"RUNNING", "QUEUED"}
        pid = (await client.backtests.status(running))["worker"]["pid"]
        with pytest.raises(ServiceError) as timeout:
            await client.backtests.wait(running, timeout=0)
        assert timeout.value.code == "WAIT_TIMEOUT"
        waiting = asyncio.create_task(client.backtests.wait(running))
        await asyncio.sleep(0.1)
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
        assert (await client.backtests.status(running))["status"] == "RUNNING"
        os.kill(owner, signal.SIGKILL if os.name == "posix" else signal.SIGTERM)
        # Do not replay an uncertain request. Wait for the dead endpoint to retire.
        async with asyncio.timeout(20):
            while (await client.service.status())["state"] != "stopped":
                await asyncio.sleep(0.05)
        after = await client.backtests.list()
        assert (await client.service.status())["service"]["pid"] != owner
        assert {e["run_id"] for e in after["runs"]} == {running, queued}
        assert all(e["status"] == "INTERRUPTED" for e in after["runs"])
        assert not (legacy / "status.json").exists()
        if os.name == "posix":
            with pytest.raises(ProcessLookupError):
                os.kill(pid, 0)
        (config.workspace_dir / "release").touch()
        await asyncio.sleep(0.2)
        for entry in entries:
            assert not (config.backtest_artifact_dir / entry["run_id"] / "summary.json").exists()
        await client.service.restart()
        assert await client.backtests.list() == after
    finally:
        await client.service.stop(force=True)


async def test_cancel_as_the_worker_finishes_keeps_one_terminal_state_and_saved_output(config, monkeypatch):
    # The business output is complete, but the Worker may still be exiting.
    source = (
        "import atexit, time\n"
        "from pathlib import Path\n"
        "def pause_exit():\n"
        "    Path('finishing').touch()\n"
        "    while not Path('release').exists():\n"
        "        time.sleep(0.05)\n"
        "atexit.register(pause_exit)\n" + STRATEGY
    )
    (config.workspace_dir / "finish.py").write_text(source, encoding="utf-8")
    manager = TaskManager(config)
    await manager.start()
    try:
        run_id = await _submit(manager, "finish.py")
        status_file = config.backtest_artifact_dir / run_id / "status.json"
        published = []
        replace_file = os.replace

        # Observe each atomic publication. A final read alone misses a rewritten terminal state.
        def observe_publication(src, dst, **kwargs):
            replace_file(src, dst, **kwargs)
            if Path(dst) == status_file:
                record = json.loads(status_file.read_bytes())
                if record["finished_at"] is not None:
                    published.append(record)

        monkeypatch.setattr(os, "replace", observe_publication)
        await _until((config.workspace_dir / "finishing").exists)
        # Schedule cancellation before releasing the Worker, even if the test host was slow to wake.
        requests = asyncio.gather(manager.cancel(run_id), manager.close(), manager.cancel(run_id))
        asyncio.get_running_loop().call_soon((config.workspace_dir / "release").touch)
        cancelled, _, again = await requests
        assert cancelled == again == await manager.status(run_id)
        assert cancelled["status"] in {"SUCCEEDED", "CANCELLED"}
        assert published == [cancelled]
        assert (await manager.show(run_id))["summary"]["strategy_file"] == "finish.py"
    finally:
        await manager.close(force=True)


async def test_legacy_history_survives_first_directory_switch_and_selective_backup(config, tmp_path):
    from investorch.api import create_backup

    previous = config.backtest_artifact_dir
    successful = previous / ("1" * 32)
    failed = previous / ("2" * 32)
    unrelated = previous / ("3" * 32)
    for folder in (successful, failed, unrelated):
        folder.mkdir(parents=True)
        request = {"run_id": folder.name, "engine": "rqalpha", "engine_version": version("rqalpha"), "runtime": {}}
        (folder / "request.json").write_text(json.dumps(request), encoding="utf-8")
        (folder / "strategy.py").write_text("raise AssertionError()", encoding="utf-8")
    (successful / "summary.json").write_text('{"cash":123}', encoding="utf-8")
    (failed / "diagnostics.json").write_text('{"status":"failed"}', encoding="utf-8")
    (failed / "execution.log").touch()
    catalog = config.workspace_dir / ".investorch-backtests.json"
    client = AsyncClient(config.root)
    try:
        assert (await client.backtests.show(successful.name))["summary"]["cash"] == 123
        assert not catalog.exists()
        await client.settings.update_many({"backtest.artifact_dir": "new-runs"})
        await client.service.restart()
        assert (await client.backtests.show(successful.name))["summary"]["cash"] == 123
        assert (await client.backtests.show(failed.name))["diagnostics"]["status"] == "failed"
        assert not (successful / "status.json").exists()
        assert not (failed / "status.json").exists()
    finally:
        await client.service.stop(force=True)
    result = create_backup(CoreConfig.load(config.root), tmp_path / "archive.zip", exclude_artifacts=True)
    files = {record["path"] for record in result["manifest"]["files"]}
    assert not any(successful.name in p or failed.name in p for p in files)
    assert f"workspace/backtests/{unrelated.name}/request.json" in files


async def test_worker_observations_filter_workspace_fields_and_reject_linked_files(config):
    manager = TaskManager(config)
    await manager.start()
    try:
        run_id = await _submit(manager, "block.py")
        folder = config.backtest_artifact_dir / run_id
        report = folder / "worker.json"
        report.write_text(
            json.dumps(
                {
                    "pid": 123,
                    "python_executable": {"key": "private"},
                    "stage": "private",
                    "core_version": ["private"],
                    "authorization": "private",
                    "error": {"message": "private"},
                }
            ),
            encoding="utf-8",
        )
        assert manager.diagnostics()["worker"]["pid"] == 123
        assert "private" not in json.dumps(manager.diagnostics())
        report.unlink()
        report.symlink_to(folder / "request.json")
        assert manager.diagnostics()["worker"] is None
        report.unlink()
    finally:
        await manager.close(force=True)
