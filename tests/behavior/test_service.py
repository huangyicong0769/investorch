"""Exercise actual process boundaries. Use only temporary roots with synthetic inputs."""

import asyncio
import inspect
import json
import os
import sqlite3
import stat
import subprocess
import sys
import zipfile
from contextlib import closing
from datetime import UTC, datetime
from decimal import Decimal
from fractions import Fraction

import httpx
import pytest

from investorch import api
from investorch.application.portfolios import PortfolioOperations
from investorch.client import transport
from investorch.contracts import ledger
from investorch.contracts.endpoint import ENDPOINT, RUNTIME, Endpoint, socket_path
from investorch.maintenance.lock import InstanceBusy, maintenance_lock
from investorch.service.http import Instance, create_app
from investorch.service.tasks import TaskManager
from tests.support.synthetic_bundle import STRATEGY, write_synthetic_bundle


@pytest.fixture
def config(tmp_path, monkeypatch, tmp_path_factory):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("MPLCONFIGDIR", str(tmp_path_factory.getbasetemp() / ".mpl-cache"))
    (tmp_path / ".rqalpha").mkdir()
    (tmp_path / ".rqalpha/config.yml").write_text("base:\n  rqdatac_uri: disabled\n")
    return api.init_core(root=tmp_path / "root")


async def _until(test):
    async with asyncio.timeout(30):
        while not test():
            await asyncio.sleep(0.03)


def test_independent_clients_share_only_the_same_physical_root(config, tmp_path):
    other = api.init_core(root=tmp_path / "other")
    link = tmp_path / "alias"
    link.symlink_to(config.root, target_is_directory=True)
    code = """import json,sys
from investorch.api import Client
c=Client(sys.argv[1])
c.portfolios.create(name="Fixture",base_currency="CNY")
print(json.dumps(c.service.status()["service"]))
"""
    paths = [config.root, link, link / "workspace" / "..", config.root, link, other.root]
    children = [
        subprocess.Popen([sys.executable, "-I", "-c", code, str(path)], stdout=subprocess.PIPE, text=True)
        for path in paths
    ]
    services = []
    for child in children:
        output, _ = child.communicate(timeout=35)
        assert child.returncode == 0
        services.append(json.loads(output))
    assert all(s == services[0] for s in services[:-1])
    assert services[-1]["pid"] != services[0]["pid"]
    assert api.Client(link).service.status()["service"] == services[0]
    assert len(api.Client(config.root).portfolios.list()) == 5
    assert len(api.Client(other.root).portfolios.list()) == 1


def test_portfolio_routes_match_service_and_both_clients(config):
    schema = create_app().openapi()
    prefix = "/v1/portfolio/"
    routes = {p.removeprefix(prefix) for p in schema["paths"] if p.startswith(prefix)}
    assert routes == set(ledger.COMMANDS)
    assert all(p.startswith("/v1/") and set(route) == {"post"} for p, route in schema["paths"].items())
    for surface, asynchronous in (
        (PortfolioOperations, True),
        (api.Client(config.root).portfolios, False),
        (api.AsyncClient(config.root).portfolios, True),
    ):
        methods = {name: fn for name, fn in inspect.getmembers(surface, callable) if not name.startswith("_")}
        assert set(methods) == routes, surface
        for name, method in methods.items():
            assert method.__name__ == name
            assert inspect.iscoroutinefunction(method) is asynchronous, name
    assert not (config.root / RUNTIME).exists()


def test_no_start_permissions_mismatch_and_stale_discovery(config, tmp_path, monkeypatch):
    client = api.Client(config.root)
    runtime = config.root / RUNTIME
    assert client.service.status()["state"] == "stopped"
    api.doctor_checks(config.root)
    assert not runtime.exists()
    runtime.mkdir(mode=0o700)
    path = runtime / ENDPOINT
    path.write_text("{incomplete")
    path.chmod(0o600)
    assert client.service.status()["state"] == "unreachable"
    original = client.service.start()["service"]
    if os.name == "posix":
        assert original["transport"] == "uds"
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        sock = socket_path(config.root)
        assert stat.S_ISSOCK(sock.stat().st_mode)
        assert stat.S_IMODE(sock.stat().st_mode) == 0o600
        for folder in (sock.parent, runtime):
            assert stat.S_IMODE(folder.stat().st_mode) == 0o700
        path.chmod(0o644)
        try:
            assert client.service.status()["code"] == "SERVICE_PERMISSIONS"
            with pytest.raises(api.ServiceError, match="permissions"):
                client.portfolios.list()
        finally:
            path.chmod(0o600)
    with monkeypatch.context() as version:
        version.setattr(transport, "VERSION", f"{transport.VERSION}+different")
        assert client.service.status()["state"] == "version_mismatch"
        with pytest.raises(api.ServiceError) as exc:
            client.portfolios.create(name="uncommitted", base_currency="CNY")
        assert exc.value.code == "VERSION_MISMATCH"
        assert client.service.stop()["state"] == "stopped"
    assert client.service.start()["service"]["pid"] != original["pid"]
    assert not client.portfolios.list()
    owner = client.service.status()["service"]
    client.portfolios.create(name="private-account-marker", base_currency="CNY")
    client.service.stop()
    assert not path.exists()
    log = (runtime / "service.log").read_text()
    assert "portfolio.create" in log and "duration_ms" in log
    assert "private-account-marker" not in log and "Bearer" not in log
    assert owner["pid"] != os.getpid()


async def test_token_guard_and_unknown_receipts_do_not_replay(config, monkeypatch, caplog):
    endpoint = Endpoint(1, "start", transport.VERSION, 12345, "secret-token")
    rejected = "rejected-fixture-token"
    caplog.set_level("INFO", logger="investorch.service")
    app = create_app(Instance(config, TaskManager(config), endpoint))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1") as client:
        headers = {"x-investorch-instance": endpoint.started_at}
        for token in ("", "Bearer " + rejected):
            response = await client.post("/v1/service/status", headers={**headers, "authorization": token}, json={})
            assert response.status_code == 403 and endpoint.token not in response.text
            assert rejected not in response.text
        headers["authorization"] = "Bearer " + endpoint.token
        response = await client.post("/v1/service/status", headers=headers, json={})
        assert response.status_code == 200 and endpoint.token not in response.text
        response = await client.post("/v1/portfolio/list", headers=headers, json={})
        assert response.status_code == 409
        # Bypass SDK preflight so the service itself must reject a nonempty, mismatched version.
        response = await client.post(
            "/v1/portfolio/create",
            headers={**headers, "x-investorch-version": f"{endpoint.version}+different"},
            json={"name": "incompatible", "base_currency": "CNY"},
        )
        assert response.status_code == 409
        assert response.json()["error"]["code"] == "VERSION_MISMATCH"
        headers["x-investorch-version"] = endpoint.version
        response = await client.post("/v1/portfolio/list", headers=headers, json={"include_archived": True})
        assert response.status_code == 200
        assert response.json()["data"] == []
        response = await client.post(
            "/v1/backtest/submit",
            headers=headers,
            json={
                "strategy_path": "test.py",
                "start_date": "2025-01-01",
                "end_date": "2025-01-02",
                "python_executable": "untrusted",
            },
        )
        assert response.status_code == 422 and "untrusted" not in response.text
    assert "service.status" in caplog.text
    assert endpoint.token not in caplog.text
    assert rejected not in caplog.text
    core = api.Client(config.root)
    core.service.start()
    original = httpx.Client.post
    attempts = []

    def lose_receipt(self, url, **kwargs):
        receipt = original(self, url, **kwargs)
        if url == "portfolio/create":
            attempts.append(receipt)
            raise httpx.ReadError("Disconnected")
        return receipt

    monkeypatch.setattr(httpx.Client, "post", lose_receipt)
    with pytest.raises(api.ServiceError) as exc:
        core.portfolios.create(name="once", base_currency="CNY")
    assert exc.value.code == "OUTCOME_UNKNOWN"
    assert len(attempts) == len(core.portfolios.list()) == 1
    for body in (b"{", b"null", b'{"error": {}}', b'{"other":true}'):
        monkeypatch.setattr(
            httpx.Client,
            "post",
            lambda session, url, *, content=body, **kwargs: (
                httpx.Response(200, content=content) if url == "portfolio/list" else original(session, url, **kwargs)
            ),
        )
        with pytest.raises(api.ServiceError) as exc:
            core.portfolios.list()
        assert exc.value.code == "OUTCOME_UNKNOWN"


def test_online_configuration_and_offline_exclusion(config, tmp_path):
    client = api.Client(config.root)
    saved = client.settings.update_many({"backtest.use_cnequity": True, "backtest.max_workers": 1})
    assert saved["backtest.use_cnequity"] is True
    assert saved.restart_required == ("backtest.use_cnequity",)
    active = client.settings.snapshot()
    assert active["backtest.use_cnequity"] is False
    assert active["backtest.max_workers"] == 1
    assert active.saved().public() == saved.public()
    assert client.service.status()["restart_required"] == ["backtest.use_cnequity"]
    assert client.service.status()["queue"]["max_workers"] == 1
    for operation in (
        lambda: api.init_core(root=config.root),
        lambda: api.migrate_portfolio(config.portfolio_db, dry_run=True),
        lambda: api.migrate_instance(root=config.root, dry_run=True),
        lambda: api.migrate_instance(root=config.root, workspace="workspace", state="state", dry_run=True),
    ):
        with pytest.raises(InstanceBusy):
            operation()
    backup = tmp_path / "test.zip"
    with pytest.raises(api.BackupError, match="in use"):
        api.create_backup(saved, backup)
    assert not backup.exists()
    config.root_config_path.write_text("broken=[\n")
    with pytest.raises(api.ConfigError):
        client.settings.reload()
    checks = {check["code"]: check for check in api.doctor_checks(config.root)}
    assert checks["config"]["status"] == "error"
    assert checks["service"]["state"] == "running"
    assert checks["worker"]["max_workers"] == 1
    after_error = client.settings.snapshot()
    assert after_error.public() == active.public()
    assert after_error.saved().public() == saved.public()
    assert after_error.restart_required == saved.restart_required

    # Clear the pending change before adding it back so a stale restart list is visible.
    config.root_config_path.write_text("format_version=1\n[backtest]\nmax_workers=1\nuse_cnequity=false\n")
    assert client.settings.reload()["restart_required"] == []
    assert client.service.status()["restart_required"] == []
    assert client.settings.saved()["backtest.use_cnequity"] is False
    config.root_config_path.write_text("format_version=1\n[backtest]\nmax_workers=2\nuse_cnequity=true\n")
    with pytest.raises(api.ConfigChangedError):
        client.settings.update_many({"backtest.max_pending": 2})
    reloaded = client.settings.reload()
    assert reloaded["restart_required"] == ["backtest.use_cnequity"]
    assert reloaded["values"]["backtest"]["use_cnequity"] is False
    assert client.settings.saved()["backtest.use_cnequity"] is True
    assert client.service.status()["queue"]["max_workers"] == 2
    client.service.restart()
    assert client.settings.snapshot()["backtest.use_cnequity"]
    assert client.service.status()["restart_required"] == []
    client.service.stop()
    api.create_backup(api.open_instance(config.root), backup)
    assert not any(RUNTIME in name for name in zipfile.ZipFile(backup).namelist())
    with maintenance_lock(config.root):
        assert client.service.status()["state"] == "unreachable"
        api.verify_backup(backup)
    assert client.service.status()["state"] == "stopped"


async def test_receipts_roundtrip_attribution_and_unknown_costs(config):
    ops = api.Client(config.root).portfolios
    remote = api.AsyncClient(config.root).portfolios
    now = datetime.now(UTC)
    broker = api.Broker("b", "local", "Local", now, now)
    account = api.BrokerAccount("a", "b", "external", "test", "stock", now, now)
    other = api.BrokerAccount("second", "other", "external-2", "another", "stock", now, now)
    ops.create_broker(broker)
    await remote.create_broker(api.Broker("other", "local", "Other", now, now))
    await remote.create_broker_account(account)
    ops.create_broker_account(other)
    assert ops.get_broker("b") == await remote.get_broker("b") == broker
    brokers = await remote.list_brokers()
    assert ops.list_brokers() == brokers
    assert sorted(item.broker_id for item in brokers) == ["b", "other"]
    assert ops.get_broker_account("second") == await remote.get_broker_account("second") == other
    assert sorted(item.broker_account_id for item in ops.list_broker_accounts()) == ["a", "second"]
    assert ops.list_broker_accounts(broker_id="b") == [account]
    assert await remote.list_broker_accounts(broker_id="other") == [other]
    a, b = [ops.create(name=name, base_currency="CNY") for name in ("Alpha", "Beta")]
    stock = api.InstrumentId("600000", "SH")
    unknown = api.InstrumentId("600001", "SH")
    await remote.initialize(
        a.id,
        positions=[
            api.OpeningPosition(stock, Decimal(3), Decimal("1.00")),
            api.OpeningPosition(unknown, Decimal(2), None),
        ],
        source="synthetic",
    )
    transfer = ops.transfer_position(
        source_portfolio_id=a.id,
        destination_portfolio_id=b.id,
        instrument=stock,
        quantity=Decimal(1),
        source="synthetic",
    )
    assert transfer.entries[1].payload.exact_cost == Fraction(1, 3)
    assert (await remote.list_ledger(b.id))[0] == transfer.entries[1]
    projected = await remote.get_state_with_attribution(a.id)
    assert projected.aggregate.holdings[stock].exact_cost == Fraction(2, 3)
    assert projected.aggregate.holdings[unknown].total_cost is None
    assert ops.get_account_state(a.id, None) == projected.accounts[None]
    assert projected.accounts[None].holdings[stock].quantity == Decimal(2)
    assert ops.get_account_state(a.id, account.broker_account_id) == api.PortfolioAccountState(a.id, "a", {}, {})
    with pytest.raises(ValueError):
        ops.record_cash_flow(a.id, amount=Decimal(10), source="test", effective_at=datetime(2025, 1, 1))
    assert len(ops.list_ledger(a.id)) == 3


async def test_disconnection_and_shutdown_drain_the_write_before_archive(config):
    client = api.Client(config.root)
    remote = api.AsyncClient(config.root)
    item = client.portfolios.create(name="before", base_currency="CNY")
    with closing(sqlite3.connect(config.portfolio_db)) as db:
        db.execute("BEGIN IMMEDIATE")
        request = asyncio.create_task(
            remote.portfolios.record_cash_flow(item.id, amount=Decimal("1.25"), source="test")
        )
        await _until(lambda: client.service.status()["in_flight"] == 1)
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request
        archive = asyncio.create_task(remote.portfolios.archive(item.id))
        await _until(lambda: client.service.status()["in_flight"] == 2)
        stopping = asyncio.create_task(remote.service.stop(force=True))
        await _until(lambda: client.service.status()["state"] == "stopping")
        assert not stopping.done() and not archive.done()
        with pytest.raises(InstanceBusy), maintenance_lock(config.root):
            pass
        db.rollback()
        await stopping
        assert (await archive).status == api.PortfolioStatus.ARCHIVED
    assert client.service.status()["state"] == "stopped"
    assert client.portfolios.get_state(item.id).cash == {"CNY": Decimal("1.25")}
    with pytest.raises(api.PortfolioArchivedError):
        await remote.portfolios.record_cash_flow(item.id, amount=Decimal("2"), source="test")
    assert len(client.portfolios.list_ledger(item.id)) == 1


@pytest.mark.parametrize("restart", [False, True])
@pytest.mark.parametrize("force", [False, True])
async def test_busy_rejection_and_explicit_shutdown_modes(config, restart, force):
    client = api.Client(config.root)
    remote = api.AsyncClient(config.root)
    client.settings.update_many({"backtest.max_workers": 1})
    write_synthetic_bundle(config.rqalpha_bundle_dir)
    (config.workspace_dir / "fixture.py").write_text(
        STRATEGY.replace(
            "    context.turn = 0",
            "    import time, pathlib\n    pathlib.Path('ready').touch()\n"
            "    while not pathlib.Path('release').exists(): time.sleep(.05)\n    context.turn = 0",
        )
    )
    before = client.service.status()["service"]
    jobs = [client.backtests.submit("fixture.py", "2025-01-06", "2025-01-10")["run_id"] for _ in range(2)]
    await _until((config.workspace_dir / "ready").exists)
    action = remote.service.restart if restart else remote.service.stop
    with pytest.raises(api.ServiceError) as exc:
        await action()
    assert exc.value.code == "SERVICE_BUSY"
    assert client.service.status()["service"] == before
    retiring = asyncio.create_task(action(wait=not force, force=force))
    if not force:
        await _until(lambda: client.service.status()["state"] == "stopping")
        with pytest.raises(api.ServiceError, match="stopping"):
            client.portfolios.list()
        (config.workspace_dir / "release").touch()
    result = await retiring
    # A backtest query below can start a stopped service. Probe discovery first.
    observed = client.service.status()
    if restart:
        assert observed["state"] == result["state"] == "running"
        assert observed["service"] == result["service"]
        assert observed["service"]["pid"] != before["pid"]
    else:
        assert observed["state"] == result["state"] == "stopped"
    assert {client.backtests.status(run)["status"] for run in jobs} == ({"CANCELLED"} if force else {"SUCCEEDED"})
